# Distributed Real-Time Chat

A multi-replica real-time chat application built with **FastAPI WebSockets**, **Redis Pub/Sub**, **PostgreSQL (`asyncpg`)**, and **Traefik v3** for dynamic Docker service discovery and load balancing.

## Architecture

```mermaid
flowchart LR
    Client["Browser / WS Client"] -->|"HTTP / WS (HTTPS / WSS in prod)"| Traefik["Traefik v3\nReverse Proxy & Load Balancer"]

    Traefik --> App1["FastAPI Replica 1"]
    Traefik --> App2["FastAPI Replica 2"]
    Traefik --> App3["FastAPI Replica 3"]

    App1 <-->|"Pub/Sub, Presence Sets,\nRate Limiting"| Redis[("Redis 7")]
    App2 <-->|"Pub/Sub, Presence Sets,\nRate Limiting"| Redis
    App3 <-->|"Pub/Sub, Presence Sets,\nRate Limiting"| Redis

    App1 <-->|"SQLAlchemy Async\n(asyncpg)"| PG[("PostgreSQL 15")]
    App2 <-->|"SQLAlchemy Async\n(asyncpg)"| PG
    App3 <-->|"SQLAlchemy Async\n(asyncpg)"| PG
```

### How It Works
- **REST Auth (`app/api/routers/auth.py`):** `/register`, `/login`, and `/logout` handle accounts using `bcrypt` password hashing (offloaded via `asyncio.to_thread`) with IP-based Redis rate limiting (`429` + `Retry-After`). Session tokens are generated with `secrets.token_urlsafe(32)`, stored as **SHA-256 hashes** in PostgreSQL with an expiry (`TOKEN_TTL_HOURS`, default 24h), purged on startup if expired, and invalidated on logout.
- **First-Message WebSocket Auth (`app/api/routers/chat.py`):** Clients open `/ws` without tokens in the query string (keeping tokens out of proxy/server logs) and send `{"type": "auth", "token": "..."}` as the first frame. Invalid or expired tokens close with code `4001`.
- **Cross-Replica Fan-Out (`app/core/redis_manager.py`):** Each FastAPI replica subscribes to Redis Pub/Sub channels (`chat:<room>`) plus a control channel (`chat:__control__`). When a user sends a message, the receiving replica persists it to PostgreSQL and publishes it to Redis so every replica broadcasts it to its local WebSocket clients. When a user creates a room via `POST /rooms` (Bearer-authenticated), all replicas receive `room_created` on `chat:__control__`, subscribe to the new room channel, and push the update live to connected clients.
- **Presence, Pagination & Observability:** Multi-tab/multi-replica online presence is refcounted in Redis (`user:<username>:connections`) and tracked per room (`room:<room>:users`). Chat history uses a composite `(room, id)` index and cursor pagination (`GET /rooms/{room}/messages?before_id=&limit=`) with UTC timestamps. Per-user message rate limiting uses a shared Redis fixed-window counter (`ratelimit:chat:<username>`), and each replica exposes `/health` (Postgres + Redis) and `/metrics` (replica ID, uptime, active sockets, message/rate-limit/auth counters).
- **Load Balancing & CI:** Traefik discovers healthy non-root `chat_app` replicas via Docker labels and routes HTTP/WebSocket traffic across them. GitHub Actions CI ([ci.yml](.github/workflows/ci.yml)) runs `pytest`, validates both Compose configs, and builds the Docker image on every push and PR.

## Tech Stack
- **Backend:** Python 3.10, FastAPI, Uvicorn, SQLAlchemy 2.0 (async), `asyncpg`, `bcrypt`
- **Messaging & State:** Redis 7 (Pub/Sub, presence sets, rate limiting)
- **Database:** PostgreSQL 15 (with SQLite + `aiosqlite` fallback for local tests)
- **Reverse Proxy:** Traefik v3 (Docker provider, Let's Encrypt ACME in `docker-compose.prod.yml`)
- **Frontend:** Vanilla HTML/CSS/JS (no `innerHTML` on user-controlled data, inline auth errors, connection status pill, exponential backoff reconnect with jitter, local timestamps, and "Load older messages")

## Quick Start (Local Docker)

```bash
cp .env.example .env
# Edit .env with your preferred local password if desired

docker compose up --build -d
docker compose ps
```

Open `http://localhost` (redirects to `/login.html`).
Traefik dashboard: `http://localhost:8080`.

### Verify PostgreSQL Persistence
```bash
# 1. Confirm DATABASE_URL uses postgresql+asyncpg:// and no chat.db mount exists
docker compose config | grep -E "DATABASE_URL|chat.db"

# 2. Register a user and send a message at http://localhost, then restart:
docker compose down
docker compose up -d

# 3. Confirm the user and message survived
docker compose exec postgres psql -U chatuser -d chatdb -c "SELECT count(*) FROM users; SELECT count(*) FROM messages;"
```

## Running Tests

```bash
pip install -r requirements-dev.txt
pytest -v
```

Tests run against an isolated temporary SQLite database and an in-memory fake Redis manager, covering:
- Password/token hashing, credential validation, and session expiry
- WebSocket first-message authentication and `4001` auth failure handling
- Message length validation (`<= 500` chars), malformed JSON handling, and rate limiting
- Multi-tab connection management and stale socket cleanup
- Recent message history ordering (newest 50 messages, chronological)
- Dynamic room creation (`POST /rooms` auth, validation, duplicate `409`, live `room_created` broadcast, and switching into the new room)
- Auth endpoint rate limiting (`429` + `Retry-After`), distributed multi-replica presence refcounting, cursor-based message pagination with timestamps, and inline error pages
- Static regression checks (`chat.html` free of `innerHTML` and `?token=` URLs)

## Load Testing (1 vs 3 Replicas)

The load test script uses `httpx` and `websockets` to open `N` concurrent WebSocket connections, authenticate via first message, send messages with `client_ts`, and report p50/p95/p99 delivery latency, throughput, and error rates.

```bash
# Test 3 replicas
docker compose up -d --scale chat_app=3
python loadtest/loadtest.py --base-url http://localhost --users 50 --messages 10 --interval 0.6 --label 3-replicas --output loadtest/results_3rep.json

# Test 1 replica
docker compose up -d --scale chat_app=1
python loadtest/loadtest.py --base-url http://localhost --users 50 --messages 10 --interval 0.6 --label 1-replica --output loadtest/results_1rep.json
```

> Measured locally on Docker Desktop (50 concurrent users × 10 messages each, `interval=0.6s`, 500 messages sent = 25,000 fan-out deliveries across all connected sockets; DB wiped between runs):

| Config | Users | Connected | Messages Received | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 replica | 50 | 50 | 18,755 | 3,531.16 | 4,292.38 | 4,410.50 | 0.0% |
| 3 replicas | 50 | 50 | 25,516 | **617.35** | **1,780.50** | **2,643.69** | 0.0% |

*Key findings:*
- Scaling from 1 to 3 replicas cut **p50 delivery latency by 82.5% (5.7× faster)** and **p95 by 58.5% (2.4× faster)** with 0% connection/auth/send errors.
- On 3 replicas, all 500 messages committed and all 25,000+ fan-out frames delivered within the 2s drain window (the extra 516 are history replays sent on connect). On 1 replica, only 18,755 frames drained in the same window (and 414/500 writes had finished before container cleanup).
- **Benchmarking lesson:** Switching `broadcast_to_local_users_in_room` to `asyncio.gather` across local sockets *regressed* 3-replica p50 latency from 886 ms to 5,289 ms due to per-socket task allocation overhead, so it was reverted in favor of an inline loop. The atomic Redis pipeline rate limiter (`INCR` + `EXPIRE NX`) and `async for` load-test receiver cut 3-replica p50 from 886 ms → **617 ms**.

## Production Deployment Checklist (AWS EC2 + Traefik HTTPS)
1. Set an AWS billing alert before launching resources.
2. Launch an EC2 instance (Ubuntu 22.04/24.04) with security group ingress rules for ports `22` (your IP), `80`, and `443`.
3. Install Docker & Docker Compose plugin, clone this repo, and point your domain's DNS `A` record to the EC2 public IP.
4. Either run the bootstrap script (`./deploy/ec2-setup.sh`) or configure manually:
   - Create `.env` from `.env.example` with strong secrets, your real `APP_DOMAIN`, `ACME_EMAIL`, and matching `DATABASE_URL` (or point `DATABASE_URL` to Amazon RDS).
   - Run:
     ```bash
     docker compose -f docker-compose.prod.yml up --build -d
     ```
5. Verify `https://<APP_DOMAIN>/health` returns `{"status":"ok","database":"online","redis":"online"}` and WebSockets connect over `wss://`.
