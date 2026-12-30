"""Unit & integration tests for the distributed chat application.

Run with:
    pip install -r requirements-dev.txt
    pytest -v
"""

import asyncio
import datetime
import json
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.api.routers import chat as chat_router
from app.core.connection_manager import ConnectionManager
from app.main import app
from app.models import database
from app.services import auth_service


class FakeRedisManager:
    """In-memory stand-in for RedisManager during unit/integration tests."""

    def __init__(self):
        self.room_users: dict[str, set[str]] = {}
        self.user_connections: dict[str, int] = {}
        self.published: list[dict] = []
        self.rate_counts: dict[str, int] = {}
        self.subscribed_rooms: list[str] = []

    async def ping(self) -> bool:
        return True

    async def publish_message(
        self,
        room: str,
        username: str,
        text: str,
        client_ts=None,
        message_id=None,
        timestamp=None,
    ) -> None:
        payload = {"type": "chat", "username": username, "text": text, "room": room}
        if message_id is not None:
            payload["id"] = message_id
        if timestamp is not None:
            payload["timestamp"] = timestamp
        if client_ts is not None:
            payload["client_ts"] = client_ts
        self.published.append(payload)
        await chat_router.manager.broadcast_to_local_users_in_room(payload, room)

    async def publish_presence(self, room: str, username: str, status: str) -> None:
        payload = {"type": "presence", "username": username, "status": status, "room": room}
        self.published.append(payload)
        await chat_router.manager.broadcast_to_local_users_in_room(payload, room)

    async def subscribe_to_room(self, room: str) -> None:
        self.subscribed_rooms.append(room)

    async def subscribe_to_control(self) -> None:
        self.subscribed_rooms.append("chat:__control__")

    async def publish_room_created(self, room: str) -> None:
        payload = {"type": "room_created", "room": room}
        self.published.append(payload)
        self.subscribed_rooms.append(room)
        chat_router.manager.add_room_to_local_sockets(room)
        await chat_router.manager.broadcast_to_all_local(payload)

    async def listen(self):
        while True:
            await asyncio.sleep(3600)
            yield {}

    async def increment_user_connections(self, username: str) -> int:
        self.user_connections[username] = self.user_connections.get(username, 0) + 1
        return self.user_connections[username]

    async def decrement_user_connections(self, username: str) -> int:
        count = self.user_connections.get(username, 0) - 1
        if count <= 0:
            self.user_connections.pop(username, None)
            return 0
        self.user_connections[username] = count
        return count

    async def add_user_to_room(self, room: str, username: str) -> None:
        self.room_users.setdefault(room, set()).add(username)

    async def remove_user_from_room(self, room: str, username: str) -> None:
        self.room_users.get(room, set()).discard(username)

    async def get_users_in_room(self, room: str) -> list[str]:
        return sorted(self.room_users.get(room, set()))

    async def check_rate_limit(
        self,
        identifier: str,
        limit: int = 10,
        window_seconds: int = 5,
        prefix: str = "ratelimit:chat",
    ) -> bool:
        key = f"{prefix}:{identifier}"
        self.rate_counts[key] = self.rate_counts.get(key, 0) + 1
        return self.rate_counts[key] <= limit

    async def close(self) -> None:
        pass


@pytest_asyncio.fixture
async def isolated_env(tmp_path, monkeypatch):
    db_path = tmp_path / "test_chat.db"
    test_engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}", echo=False)
    test_session_local = sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)

    monkeypatch.setattr(database, "engine", test_engine)
    monkeypatch.setattr(database, "AsyncSessionLocal", test_session_local)
    monkeypatch.setattr(auth_service, "AsyncSessionLocal", test_session_local)
    monkeypatch.setattr(chat_router, "AsyncSessionLocal", test_session_local)

    import app.main as main_module
    monkeypatch.setattr(main_module, "AsyncSessionLocal", test_session_local)

    fake_redis = FakeRedisManager()
    monkeypatch.setattr(chat_router, "redis_manager", fake_redis)
    monkeypatch.setattr(chat_router, "manager", ConnectionManager(fake_redis))

    await database.init_db()
    async with test_session_local() as session:
        for name in ["General", "Random"]:
            session.add(database.Room(name=name))
        await session.commit()

    yield test_session_local, fake_redis

    await test_engine.dispose()


def test_security_and_compose_static_checks():
    root = Path(__file__).resolve().parent.parent
    chat_html = (root / "static" / "chat.html").read_text(encoding="utf-8")
    assert "innerHTML" not in chat_html, "chat.html must not use innerHTML"
    assert "/ws?token=" not in chat_html, "WS token must not be passed in the URL"

    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    assert "postgresql+asyncpg://" in compose
    assert "./chat.db:/app/chat.db" not in compose


def test_validate_credentials():
    assert auth_service.validate_credentials("alice_01", "secret123") is None
    assert auth_service.validate_credentials("<script>", "secret123") is not None
    assert auth_service.validate_credentials("ab", "secret123") is not None
    assert auth_service.validate_credentials("alice", "123") is not None
    assert auth_service.validate_credentials("alice", "a" * 73) is not None


@pytest.mark.asyncio
async def test_auth_hashes_tokens_and_enforces_expiry(isolated_env):
    session_local, _ = isolated_env

    reg = await auth_service.register("alice_1", "strongpass")
    assert reg["success"] is True
    raw_token = reg["token"]

    async with session_local() as session:
        row = (await session.execute(select(database.Session))).scalar_one()
        assert row.token_hash != raw_token
        assert row.token_hash == auth_service.hash_token(raw_token)
        assert row.expires_at > database.utcnow()

    dup = await auth_service.register("alice_1", "strongpass")
    assert dup["success"] is False
    assert dup["status_code"] == 409

    bad = await auth_service.login("alice_1", "wrongpass")
    assert bad["success"] is False

    valid = await auth_service.validate_token(raw_token)
    assert valid == {"success": True, "username": "alice_1"}

    # Force expiry and verify token is rejected and deleted
    async with session_local() as session:
        await session.execute(
            update(database.Session).values(
                expires_at=database.utcnow() - datetime.timedelta(minutes=1)
            )
        )
        await session.commit()

    expired = await auth_service.validate_token(raw_token)
    assert expired["success"] is False
    async with session_local() as session:
        remaining = (await session.execute(select(database.Session))).scalars().all()
        assert remaining == []


@pytest.mark.asyncio
async def test_connection_manager_prunes_stale_sockets_and_handles_multi_tab():
    fake_redis = FakeRedisManager()
    cm = ConnectionManager(fake_redis)

    dead_ws = AsyncMock()
    dead_ws.send_text.side_effect = RuntimeError("broken pipe")
    alive_ws = AsyncMock()

    await cm.connect(dead_ws, "bob", ["General"])
    await cm.connect(alive_ws, "bob", ["General"])
    assert len(cm.active_connections["bob"]) == 2

    await cm.broadcast_to_local_users_in_room({"type": "chat", "text": "hi"}, "General")

    # dead_ws removed, alive_ws kept, bob stays online
    assert cm.active_connections["bob"] == {alive_ws}
    assert "bob" in fake_redis.room_users["General"]

    await cm.disconnect(alive_ws, "bob")
    assert "bob" not in cm.active_connections
    assert "bob" not in fake_redis.room_users["General"]


def test_websocket_auth_validation_length_and_rate_limit(isolated_env, monkeypatch):
    monkeypatch.setattr(chat_router, "RATE_LIMIT_MESSAGES", 2)

    with TestClient(app) as client:
        # Register user via REST endpoint
        resp = client.post("/register", json={"username": "tester1", "password": "password123"})
        assert resp.status_code == 200
        token = resp.json()["token"]

        # Invalid auth closes cleanly with 4001
        with client.websocket_connect("/ws") as ws:
            ws.send_text(json.dumps({"type": "auth", "token": "bad-token"}))
            err = ws.receive_json()
            assert err["type"] == "error"

        def recv_non_presence(ws):
            while True:
                msg = ws.receive_json()
                if msg.get("type") != "presence":
                    return msg

        # Valid first-message auth flow
        with client.websocket_connect("/ws") as ws:
            ws.send_text(json.dumps({"type": "auth", "token": token}))
            assert ws.receive_json()["type"] == "auth_ok"
            assert recv_non_presence(ws)["type"] == "room_list"
            assert recv_non_presence(ws)["type"] == "room_switched"
            assert recv_non_presence(ws)["type"] == "presence_list"

            # Malformed JSON returns error without closing socket
            ws.send_text("{not valid json")
            assert "Invalid JSON" in recv_non_presence(ws)["message"]

            # Oversized message (>500 chars) is rejected
            ws.send_text(json.dumps({"type": "chat", "room": "General", "text": "x" * 501}))
            assert "too long" in recv_non_presence(ws)["message"].lower()

            # Valid messages pass up to rate limit
            ws.send_text(json.dumps({"type": "chat", "room": "General", "text": "hello 1"}))
            assert recv_non_presence(ws)["text"] == "hello 1"

            ws.send_text(json.dumps({"type": "chat", "room": "General", "text": "hello 2"}))
            assert recv_non_presence(ws)["text"] == "hello 2"

            # Third message hits rate limit
            ws.send_text(json.dumps({"type": "chat", "room": "General", "text": "hello 3"}))
            assert "rate limit" in recv_non_presence(ws)["message"].lower()

        # Logout via Authorization header invalidates token
        logout_resp = client.post("/logout", headers={"Authorization": f"Bearer {token}"})
        assert logout_resp.status_code == 200
        with client.websocket_connect("/ws") as ws:
            ws.send_text(json.dumps({"type": "auth", "token": token}))
            err = ws.receive_json()
            assert err["type"] == "error"


@pytest.mark.asyncio
async def test_send_history_returns_newest_50_in_order(isolated_env):
    session_local, _ = isolated_env
    async with session_local() as session:
        for i in range(60):
            session.add(database.Message(username="alice", text=f"msg-{i}", room="General"))
        await session.commit()

    ws = AsyncMock()
    await chat_router.manager.connect(ws, "alice", ["General"])
    await chat_router.send_history(ws, "alice", "General")

    payloads = [json.loads(call.args[0]) for call in ws.send_text.call_args_list]
    sent_texts = [p["text"] for p in payloads if p.get("type") == "chat"]
    assert len(sent_texts) == 50
    assert sent_texts[0] == "msg-10"
    assert sent_texts[-1] == "msg-59"


def test_dynamic_room_creation(isolated_env):
    with TestClient(app) as client:
        # Unauthenticated request rejected
        unauth = client.post("/rooms", json={"name": "DevOps"})
        assert unauth.status_code == 401

        reg = client.post("/register", json={"username": "creator1", "password": "password123"})
        token = reg.json()["token"]
        headers = {"Authorization": f"Bearer {token}"}

        # Invalid / XSS room name rejected
        bad = client.post("/rooms", json={"name": "<script>"}, headers=headers)
        assert bad.status_code == 400

        # Valid room created and immediately visible to already-connected socket
        with client.websocket_connect("/ws") as ws:
            ws.send_text(json.dumps({"type": "auth", "token": token}))
            assert ws.receive_json()["type"] == "auth_ok"

            created = client.post("/rooms", json={"name": "DevOps"}, headers=headers)
            assert created.status_code == 201
            assert created.json() == {"success": True, "room": "DevOps"}

            # Duplicate rejected
            dup = client.post("/rooms", json={"name": "DevOps"}, headers=headers)
            assert dup.status_code == 409

            # Socket receives room_created and can switch into it immediately
            seen_created = False
            for _ in range(10):
                msg = ws.receive_json()
                if msg.get("type") == "room_created" and msg.get("room") == "DevOps":
                    seen_created = True
                    break
            assert seen_created, "Expected room_created event on connected socket"

            ws.send_text(json.dumps({"type": "switch_room", "room": "DevOps"}))
            switched = False
            for _ in range(10):
                msg = ws.receive_json()
                if msg.get("type") == "room_switched" and msg.get("room") == "DevOps":
                    switched = True
                    break
            assert switched, "Expected to switch into newly created room"

        assert "DevOps" in client.get("/rooms").json()["rooms"]


def test_metrics_endpoint_and_nonroot_dockerfile(isolated_env):
    root = Path(__file__).resolve().parent.parent
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "USER appuser" in dockerfile, "Dockerfile should run as non-root user"

    with TestClient(app) as client:
        resp = client.get("/metrics")
        assert resp.status_code == 200
        data = resp.json()
        for key in (
            "replica_id",
            "uptime_seconds",
            "active_local_users",
            "active_local_sockets",
            "messages_sent_total",
            "rate_limit_hits_total",
            "auth_failures_total",
            "rooms_created_total",
        ):
            assert key in data


def test_auth_rate_limiting_and_inline_error_pages(isolated_env, monkeypatch):
    from app.api.routers import auth as auth_router

    monkeypatch.setattr(auth_router, "AUTH_RATE_LIMIT_REQUESTS", 2)

    root = Path(__file__).resolve().parent.parent
    for page in ("login.html", "register.html"):
        html = (root / "static" / page).read_text(encoding="utf-8")
        assert "alert(" not in html, f"{page} should use inline errors instead of alert()"

    with TestClient(app) as client:
        assert client.post("/login", json={"username": "nobody", "password": "wrong"}).status_code == 401
        assert client.post("/login", json={"username": "nobody", "password": "wrong"}).status_code == 401
        throttled = client.post("/login", json={"username": "nobody", "password": "wrong"})
        assert throttled.status_code == 429
        assert "Retry-After" in throttled.headers


@pytest.mark.asyncio
async def test_distributed_multi_replica_presence_counting():
    shared_redis = FakeRedisManager()
    replica_a = ConnectionManager(shared_redis)
    replica_b = ConnectionManager(shared_redis)
    ws_a = AsyncMock()
    ws_b = AsyncMock()

    await replica_a.connect(ws_a, "dana", ["General"])
    await replica_b.connect(ws_b, "dana", ["General"])
    assert shared_redis.user_connections["dana"] == 2
    assert "dana" in shared_redis.room_users["General"]

    # Closing Tab 1 on replica A must NOT mark dana offline while Tab 2 lives on replica B
    await replica_a.disconnect(ws_a, "dana")
    assert shared_redis.user_connections["dana"] == 1
    assert "dana" in shared_redis.room_users["General"]

    # Closing last tab on replica B marks dana offline globally
    await replica_b.disconnect(ws_b, "dana")
    assert "dana" not in shared_redis.user_connections
    assert "dana" not in shared_redis.room_users["General"]


@pytest.mark.asyncio
async def test_message_cursor_pagination_and_timestamps(isolated_env):
    session_local, _ = isolated_env
    async with session_local() as session:
        for i in range(12):
            session.add(database.Message(username="alice", text=f"m-{i}", room="General"))
        await session.commit()

    with TestClient(app) as client:
        assert client.get("/rooms/General/messages").status_code == 401
        reg = client.post("/register", json={"username": "pager1", "password": "password123"})
        headers = {"Authorization": f"Bearer {reg.json()['token']}"}

        assert client.get("/rooms/NoSuchRoom/messages", headers=headers).status_code == 404

        page1 = client.get("/rooms/General/messages?limit=5", headers=headers).json()
        assert [m["text"] for m in page1["messages"]] == ["m-7", "m-8", "m-9", "m-10", "m-11"]
        assert page1["has_more"] is True
        assert all(m["timestamp"] and m["timestamp"].endswith("Z") for m in page1["messages"])

        oldest_id = page1["messages"][0]["id"]
        page2 = client.get(f"/rooms/General/messages?before_id={oldest_id}&limit=5", headers=headers).json()
        assert [m["text"] for m in page2["messages"]] == ["m-2", "m-3", "m-4", "m-5", "m-6"]
        assert page2["has_more"] is True

        oldest_id_2 = page2["messages"][0]["id"]
        page3 = client.get(f"/rooms/General/messages?before_id={oldest_id_2}&limit=5", headers=headers).json()
        assert [m["text"] for m in page3["messages"]] == ["m-0", "m-1"]
        assert page3["has_more"] is False
