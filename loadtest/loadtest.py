"""Async WebSocket load test for comparing 1 replica vs 3 replicas.

Uses only stdlib + httpx + websockets.

Example usage:
    python loadtest/loadtest.py --base-url http://localhost --users 50 --messages 10 --interval 0.6 --label 3-replicas --output loadtest/results_3rep.json
    python loadtest/loadtest.py --base-url http://localhost --users 50 --messages 10 --interval 0.6 --label 1-replica --output loadtest/results_1rep.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import websockets


@dataclass
class Stats:
    connected: int = 0
    connect_errors: int = 0
    auth_errors: int = 0
    send_errors: int = 0
    rate_limit_errors: int = 0
    messages_sent: int = 0
    messages_received: int = 0
    latencies_ms: list[float] = field(default_factory=list)


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (p / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (idx - lo)


async def register_user(client: httpx.AsyncClient, username: str, password: str) -> str:
    resp = await client.post("/register", json={"username": username, "password": password})
    if resp.status_code == 409:
        resp = await client.post("/login", json={"username": username, "password": password})
    resp.raise_for_status()
    return resp.json()["token"]


async def run_virtual_user(
    ws_url: str,
    username: str,
    token: str,
    room: str,
    messages_per_user: int,
    interval_s: float,
    stats: Stats,
    ready_event: asyncio.Event,
    start_event: asyncio.Event,
    connected_counter: list[int],
    total_users: int,
) -> None:
    try:
        async with websockets.connect(ws_url, open_timeout=15, ping_interval=20) as ws:
            await ws.send(json.dumps({"type": "auth", "token": token}))
            auth_resp = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if auth_resp.get("type") != "auth_ok":
                stats.auth_errors += 1
                return

            stats.connected += 1
            connected_counter[0] += 1
            if connected_counter[0] >= total_users:
                ready_event.set()

            async def receiver() -> None:
                try:
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        if msg.get("type") == "chat":
                            stats.messages_received += 1
                            client_ts = msg.get("client_ts")
                            if isinstance(client_ts, (int, float)) and msg.get("username") == username:
                                stats.latencies_ms.append(time.time() * 1000.0 - client_ts)
                        elif msg.get("type") == "error":
                            err_msg = str(msg.get("message", "")).lower()
                            if "rate limit" in err_msg:
                                stats.rate_limit_errors += 1
                            else:
                                stats.send_errors += 1
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass

            recv_task = asyncio.create_task(receiver())
            await start_event.wait()

            for i in range(messages_per_user):
                payload = {
                    "type": "chat",
                    "room": room,
                    "text": f"[{username}] loadtest #{i}",
                    "client_ts": time.time() * 1000.0,
                }
                try:
                    await ws.send(json.dumps(payload))
                    stats.messages_sent += 1
                except Exception:
                    stats.send_errors += 1
                    break
                if interval_s > 0:
                    await asyncio.sleep(interval_s)

            # Allow trailing echoes to arrive before closing
            await asyncio.sleep(2.0)
            recv_task.cancel()
            try:
                await recv_task
            except asyncio.CancelledError:
                pass
    except Exception:
        stats.connect_errors += 1


async def main() -> None:
    parser = argparse.ArgumentParser(description="Distributed Chat WebSocket Load Tester")
    parser.add_argument("--base-url", default="http://localhost", help="HTTP base URL (e.g. http://localhost)")
    parser.add_argument("--users", type=int, default=50, help="Concurrent WebSocket users")
    parser.add_argument("--messages", type=int, default=10, help="Messages sent per user")
    parser.add_argument("--interval", type=float, default=0.6, help="Seconds between messages per user")
    parser.add_argument("--room", default="General", help="Room name to target")
    parser.add_argument("--label", default="run", help="Label for this test run (e.g. 1-replica, 3-replicas)")
    parser.add_argument("--output", default="", help="Optional path to write JSON summary")
    args = parser.parse_args()

    base_url = args.base_url.rstrip("/")
    ws_url = base_url.replace("https://", "wss://").replace("http://", "ws://") + "/ws"
    run_id = uuid.uuid4().hex[:6]

    print(f"[{args.label}] Registering {args.users} users against {base_url}...")
    tokens: list[tuple[str, str]] = []
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        reg_tasks = [
            register_user(client, f"lt_{run_id}_{i}", "LoadTestPass123!")
            for i in range(args.users)
        ]
        results = await asyncio.gather(*reg_tasks, return_exceptions=True)

    auth_failures = 0
    for i, res in enumerate(results):
        if isinstance(res, Exception):
            auth_failures += 1
        else:
            tokens.append((f"lt_{run_id}_{i}", res))

    stats = Stats(auth_errors=auth_failures)
    ready_event = asyncio.Event()
    start_event = asyncio.Event()
    connected_counter = [0]

    print(f"[{args.label}] Opening {len(tokens)} WebSocket connections to {ws_url}...")
    tasks = [
        asyncio.create_task(
            run_virtual_user(
                ws_url,
                username,
                token,
                args.room,
                args.messages,
                args.interval,
                stats,
                ready_event,
                start_event,
                connected_counter,
                len(tokens),
            )
        )
        for username, token in tokens
    ]

    try:
        await asyncio.wait_for(ready_event.wait(), timeout=20.0)
    except asyncio.TimeoutError:
        print(f"[{args.label}] Warning: only {stats.connected}/{len(tokens)} connected within 20s")

    t0 = time.perf_counter()
    start_event.set()
    await asyncio.gather(*tasks)
    elapsed_s = max(time.perf_counter() - t0, 0.001)

    total_errors = stats.connect_errors + stats.auth_errors + stats.send_errors
    total_ops = max(args.users + stats.messages_sent, 1)
    summary = {
        "label": args.label,
        "target_users": args.users,
        "connected": stats.connected,
        "messages_sent": stats.messages_sent,
        "messages_received": stats.messages_received,
        "elapsed_seconds": round(elapsed_s, 2),
        "send_throughput_msg_s": round(stats.messages_sent / elapsed_s, 2),
        "p50_ms": round(percentile(stats.latencies_ms, 50), 2),
        "p95_ms": round(percentile(stats.latencies_ms, 95), 2),
        "p99_ms": round(percentile(stats.latencies_ms, 99), 2),
        "connect_errors": stats.connect_errors,
        "auth_errors": stats.auth_errors,
        "send_errors": stats.send_errors,
        "rate_limit_errors": stats.rate_limit_errors,
        "error_rate_pct": round((total_errors / total_ops) * 100.0, 2),
    }

    print("\n| Metric | Value |")
    print("|---|---|")
    for k, v in summary.items():
        print(f"| {k} | {v} |")

    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"\nSaved results to {out_path}")


if __name__ == "__main__":
    asyncio.run(main())
