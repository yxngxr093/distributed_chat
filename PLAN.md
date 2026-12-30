# Distributed Chat — Cleaned-Up Roadmap & Action Plan

This document reconciles the original roadmap (`rdmap_ocr.txt`) with the actual state of the codebase, clearly separating **explicit decisions** from **silent drift**, and tracking what is **done** vs **still pending**.

---

## 1. Decisions vs. Silent Drift (vs. Original Roadmap)

### Explicitly Decided Changes
- **Nginx -> Traefik:** Replaced Nginx with Traefik v3 for Docker-native service discovery and dynamic load balancing.
- **Simple token auth -> Full auth rework:** Upgraded to `bcrypt` password hashing and dedicated `/register`, `/login`, `/logout` REST endpoints + separate HTML pages (`login.html`, `register.html`).
- **Auth moved out of WebSocket message types:** Separated registration/login into REST endpoints; WebSocket now handles session authentication via the first JSON frame (`{"type": "auth", "token": "..."}`).

### Explicitly Deferred
- **Dynamic room creation (`POST /rooms`):** The `Room` table and `GET /rooms` exist with 4 seeded rooms (`General`, `Random`, `Tech`, `Gaming`), but user-driven room creation is still deferred.
- **PostgreSQL migration:** Originally deferred until after Traefik — **now implemented in config** (`postgresql+asyncpg://` in both compose files, `./chat.db` mount removed), **pending live Docker verification**.

### Silent Drift (Original Week 3 vs. What Actually Happened)
- **Redis Pub/Sub + multi-server scaling** (originally Weeks 6–7) was pulled forward ahead of original Week 3 polish.
- **Current reality check (some earlier notes were stale):**
  - Online/offline presence: **already implemented** (Redis sets + Pub/Sub).
  - Typing indicators: **already implemented** (`type: "typing"`).
  - Message length check (`len(text) > 500`): **already fixed** in `app/api/routers/chat.py`.
  - Message/room/user `innerHTML` XSS: **already fixed** — the remaining XSS was specifically in `updateTypingDisplay()`, which is **now fixed**.
  - Rate limiting: was missing — **now implemented** in Redis (`ratelimit:chat:<username>`).

---

## 2. Status Checklist

### Completed in Code (This Cleanup)
- [x] Removed stale `./chat.db:/app/chat.db` mount from `docker-compose.yml` and unused `app_data` mount from `docker-compose.prod.yml`.
- [x] Externalized secrets and Traefik/domain settings into environment variables (`.env.example`, required vars in `docker-compose.prod.yml`).
- [x] Fixed `SQL_ECHO` default (`false` instead of hardcoded `echo=True`).
- [x] Removed remaining XSS in `static/chat.html` (`updateTypingDisplay()` now uses DOM nodes; zero `innerHTML` left).
- [x] Secured token handling:
  - Tokens stored as SHA-256 hashes (`sessions.token_hash`), never plaintext.
  - Token expiration added (`sessions.expires_at`, default `TOKEN_TTL_HOURS=24`).
  - Legacy plaintext `sessions` table automatically recreated on startup inside `init_db()`.
  - WebSocket auth moved from `?token=...` query string to first JSON message with timeout and close code `4001`.
  - Client stops infinite reconnect loop on `4001` and redirects to `/login.html`.
  - `/logout` supports `Authorization: Bearer <token>` header (used by `chat.html`).
- [x] Offloaded `bcrypt` hashing/verification to `asyncio.to_thread()` so logins don't block the event loop.
- [x] Added username/password validation and `IntegrityError` handling on duplicate concurrent registrations.
- [x] Fixed stale connection & multi-tab handling in `ConnectionManager` and added full `try/except/finally` cleanup in `websocket_endpoint`.
- [x] Fixed `send_history` to return the **newest** 50 messages in chronological order (previously returned oldest 50).
- [x] Added Redis-backed fixed-window rate limiting on chat messages.
- [x] Replaced deprecated `@app.on_event("startup")` with FastAPI `lifespan` + clean shutdown; `/health` now checks both Postgres and Redis; fixed `uvicorn.run("app.main:app", ...)`.
- [x] Cleaned `requirements.txt`, added `requirements-dev.txt`, updated `.gitignore` and `.dockerignore`.
- [x] Added `tests/test_app.py`, `loadtest/loadtest.py`, and rewrote `README.md` with a Mermaid architecture diagram.

### Completed & Verified Live (Docker Desktop + Ephemeral Pytest Container)
- [x] **Run the test suite:** `pytest -v` passed **11/11** (added [pytest.ini](file:///f:/ik/prj/distributed_chat/pytest.ini)).
- [x] **Verify Postgres persistence live:**
  - `/health` returned `{"status":"ok","database":"online","redis":"online"}`.
  - `DATABASE_URL` uses `postgresql+asyncpg://...`, no `./chat.db` volume mount exists.
  - `sessions` table stores 64-char SHA-256 `token_hash` values with valid `expires_at`.
  - `users` (`1`) and `messages` (`1`) survived `docker compose down` → `docker compose up -d`.
  - Live testing caught & fixed a race condition where Redis `"online"` presence could arrive before `auth_ok` (now `auth_ok` is always sent before `manager.connect()`).
- [x] **Run 1-replica vs. 3-replica load test** (50 users × 10 msgs, `interval=0.6s`, 500 sent / 25,000 fan-out deliveries, DB wiped between runs):
  - **1 replica:** p50 **3,531.16 ms**, p95 **4,292.38 ms**, p99 **4,410.50 ms**, 18,755 received in drain window, 0.0% errors.
  - **3 replicas:** p50 **617.35 ms**, p95 **1,780.50 ms**, p99 **2,643.69 ms**, 25,516 received (incl. history replays), 0.0% errors (**5.7× lower p50, 2.4× lower p95**).
- [x] **Performance experiment & revert:** Tested `asyncio.gather` for local WebSocket fan-out; it regressed 3-replica p50 from 886 ms → 5,289 ms due to per-socket task allocation overhead and was reverted. Kept the atomic Redis rate-limit pipeline (`INCR` + `EXPIRE NX`) and `async for` receiver cleanup (improved 3-replica p50 from 886 ms → **617 ms**).
- [x] **Live security & resilience checks passed:**
  - XSS username registration rejected (`400`).
  - Invalid WebSocket token closed with code `4001`.
  - Cross-client delivery worked; 12 rapid messages persisted exactly **10** and rate-limited **2** (`10 / 5s`).
  - `Authorization: Bearer <token>` logout invalidated session tokens immediately.
  - Stopping `chat_app-3` left `/health` returning `200 OK`; restarted replica returned to `healthy`.
- [x] **Dynamic room creation across replicas:** Implemented `POST /rooms` (Bearer auth, validation, `IntegrityError` -> `409`), Redis `chat:__control__` pub/sub channel so all replicas subscribe and broadcast `room_created` live, and a "+ Room" form in [chat.html](file:///f:/ik/prj/distributed_chat/static/chat.html). Verified live across 2 connected WebSocket clients + `pytest`.
- [x] **Production hardening & CI:** Added per-replica `/metrics` ([metrics.py](file:///f:/ik/prj/distributed_chat/app/core/metrics.py)), DB-fallback race fix for switching into newly created rooms, non-root `appuser` in [Dockerfile](file:///f:/ik/prj/distributed_chat/Dockerfile), executable bit on [ec2-setup.sh](file:///f:/ik/prj/distributed_chat/deploy/ec2-setup.sh), and GitHub Actions CI ([ci.yml](file:///f:/ik/prj/distributed_chat/.github/workflows/ci.yml)).
- [x] **Round 2 reliability & UX upgrades:** Distributed multi-replica presence refcounting (`user:<username>:connections`), auth endpoint rate limiting (`429` + `Retry-After`), composite DB index `ix_messages_room_id`, expired-session startup purge, cursor pagination (`GET /rooms/{room}/messages`), message IDs & UTC timestamps, inline auth errors (removed `alert()`), connection status pill, and exponential backoff reconnect with jitter.
- [x] **AWS EC2 bootstrap script added:** [deploy/ec2-setup.sh](file:///f:/ik/prj/distributed_chat/deploy/ec2-setup.sh).

### Remaining Manual Steps (Require Your Accounts)
- [ ] **Deploy to AWS EC2** (set billing alert first, open 22/80/443, configure DNS `A` record, run `./deploy/ec2-setup.sh`, confirm `https://<domain>/health` and `wss://`).
- [ ] **Review & commit:** Untracked/ignored leftovers (`distributed_chat.zip`, `backup/`, `rdmap.pdf`, `.env`, `loadtest/results_*.json`) are kept out of git via `.gitignore`; review `git status` and commit when ready.

---

## 3. Honest Resume Bullet (Ready to Use — Measured Numbers)

> **Avoid:** "replacing polling" (never existed) or claiming "deployed" until AWS is live.

**Ready now (local Docker verified + benchmarked):**
- Built a horizontally scalable real-time chat system with **FastAPI WebSockets**, **Redis Pub/Sub**, **PostgreSQL (`asyncpg`)**, and **Traefik v3** dynamic load balancing across 3 container replicas.
- Implemented cross-replica presence (refcounted in Redis), dynamic room creation synced via `chat:__control__`, cursor-based message pagination, atomic Redis rate limiting (chat + auth), `bcrypt` auth with expiring SHA-256-hashed sessions, first-message WebSocket auth, per-replica `/metrics`, non-root Docker image, GitHub Actions CI, and pytest coverage (11/11 passing).
- Benchmarked 1 vs. 3 replicas with 50 concurrent WebSocket clients (25,000 fan-out deliveries): **3 replicas cut p50 delivery latency 5.7× (3,531 ms → 617 ms) and p95 latency 2.4× (4,292 ms → 1,781 ms) with 0% error rate.**

**After AWS deployment is live:**
- Add: *"Deployed on AWS EC2 with Docker Compose and Traefik-managed Let's Encrypt TLS (`wss://`)."*
