import asyncio
import json
import os
import re
from typing import Optional
from fastapi import APIRouter, Header, HTTPException, WebSocket, WebSocketDisconnect, status
from fastapi.websockets import WebSocketState
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.core.connection_manager import ConnectionManager
from app.core.logger import logger
from app.core.metrics import metrics
from app.core.redis_manager import RedisManager
from app.models.database import AsyncSessionLocal, Message, Room
from app.services.auth_service import validate_token

router = APIRouter()

AUTH_TIMEOUT_SECONDS = float(os.getenv("WS_AUTH_TIMEOUT_SECONDS", "10"))
MAX_MESSAGE_LENGTH = 500
RATE_LIMIT_MESSAGES = int(os.getenv("RATE_LIMIT_MESSAGES", "10"))
RATE_LIMIT_WINDOW_SECONDS = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "5"))
WS_AUTH_CLOSE_CODE = 4001
ROOM_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{1,31}$")

redis_manager = RedisManager()
manager = ConnectionManager(redis_manager)


class CreateRoomRequest(BaseModel):
    name: str


async def redis_listener() -> None:
    while True:
        try:
            async for message in redis_manager.listen():
                msg_type = message.get("type")
                room = message.get("room")
                if msg_type == "room_created" and room:
                    await redis_manager.subscribe_to_room(room)
                    manager.add_room_to_local_sockets(room)
                    for username in list(manager.active_connections.keys()):
                        try:
                            await redis_manager.add_user_to_room(room, username)
                        except Exception as exc:
                            logger.warning(f"Failed to add {username} to new room {room}: {exc}")
                    await manager.broadcast_to_all_local(message)
                    logger.info(f"Subscribed to dynamically created room: {room}")
                elif room:
                    await manager.broadcast_to_local_users_in_room(message, room)
        except asyncio.CancelledError:
            logger.info("Redis listener cancelled; shutting down cleanly")
            raise
        except Exception as exc:
            logger.error(f"Redis listener error: {exc}; retrying in 1s")
            await asyncio.sleep(1)


def _format_message(msg: Message) -> dict:
    return {
        "type": "chat",
        "id": msg.id,
        "username": msg.username,
        "text": msg.text,
        "room": msg.room,
        "timestamp": msg.timestamp.isoformat() + "Z" if msg.timestamp else None,
    }


async def send_history(websocket: WebSocket, username: str, room: str) -> None:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Message)
            .where(Message.room == room)
            .order_by(Message.id.desc())
            .limit(50)
        )
        messages = list(reversed(result.scalars().all()))

    for msg in messages:
        ok = await manager.send_to_socket(_format_message(msg), websocket, username)
        if not ok:
            return


@router.get("/rooms")
async def get_rooms():
    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Room).order_by(Room.id.asc()))
        rooms = result.scalars().all()
        return {"rooms": [r.name for r in rooms]}


@router.get("/rooms/{room}/messages")
async def get_room_messages(
    room: str,
    before_id: Optional[int] = None,
    limit: int = 50,
    authorization: Optional[str] = Header(default=None),
):
    token = ""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()

    auth_result = await validate_token(token)
    if not auth_result["success"]:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=auth_result["error"],
        )

    safe_limit = max(1, min(limit, 100))
    async with AsyncSessionLocal() as session:
        room_exists = (
            await session.execute(select(Room).where(Room.name == room))
        ).scalar_one_or_none()
        if not room_exists:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Room not found")

        query = select(Message).where(Message.room == room)
        if before_id is not None:
            query = query.where(Message.id < before_id)
        query = query.order_by(Message.id.desc()).limit(safe_limit + 1)

        rows = list((await session.execute(query)).scalars().all())

    has_more = len(rows) > safe_limit
    page = list(reversed(rows[:safe_limit]))
    return {
        "room": room,
        "messages": [_format_message(m) for m in page],
        "has_more": has_more,
    }


@router.post("/rooms", status_code=status.HTTP_201_CREATED)
async def create_room(
    req: CreateRoomRequest,
    authorization: Optional[str] = Header(default=None),
):
    token = ""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()

    auth_result = await validate_token(token)
    if not auth_result["success"]:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=auth_result["error"],
        )

    room_name = req.name.strip() if isinstance(req.name, str) else ""
    if not ROOM_NAME_PATTERN.match(room_name):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Room name must be 2-32 characters (letters, numbers, _ or -)",
        )

    async with AsyncSessionLocal() as session:
        existing = await session.execute(select(Room).where(Room.name == room_name))
        if existing.scalar_one_or_none():
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Room already exists",
            )

        session.add(Room(name=room_name))
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Room already exists",
            )

    await redis_manager.publish_room_created(room_name)
    metrics.rooms_created += 1
    logger.info(f"Room '{room_name}' created by {auth_result['username']}")
    return {"success": True, "room": room_name}


async def _authenticate_websocket(websocket: WebSocket) -> str | None:
    """Authenticate via first JSON message so tokens never appear in URLs or logs."""
    try:
        raw = await asyncio.wait_for(websocket.receive_text(), timeout=AUTH_TIMEOUT_SECONDS)
        payload = json.loads(raw)
    except asyncio.TimeoutError:
        await websocket.send_text(json.dumps({"type": "error", "message": "Authentication timeout"}))
        await websocket.close(code=WS_AUTH_CLOSE_CODE)
        return None
    except (json.JSONDecodeError, ValueError):
        await websocket.send_text(json.dumps({"type": "error", "message": "Invalid auth payload"}))
        await websocket.close(code=WS_AUTH_CLOSE_CODE)
        return None

    if not isinstance(payload, dict) or payload.get("type") != "auth":
        await websocket.send_text(json.dumps({"type": "error", "message": "Authentication required"}))
        await websocket.close(code=WS_AUTH_CLOSE_CODE)
        return None

    token = payload.get("token", "")
    result = await validate_token(token)
    if not result["success"]:
        metrics.auth_failures += 1
        await websocket.send_text(json.dumps({"type": "error", "message": result["error"]}))
        await websocket.close(code=WS_AUTH_CLOSE_CODE)
        return None

    return result["username"]


@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()

    try:
        username = await _authenticate_websocket(websocket)
    except WebSocketDisconnect:
        return
    except Exception as exc:
        logger.warning(f"Unexpected error during WebSocket auth: {exc}")
        try:
            await websocket.close(code=1011)
        except Exception:
            pass
        return

    if username is None:
        return

    async with AsyncSessionLocal() as session:
        room_result = await session.execute(select(Room))
        db_rooms = room_result.scalars().all()
        available_rooms = [r.name for r in db_rooms]
        if not available_rooms:
            general = Room(name="General")
            session.add(general)
            await session.commit()
            available_rooms = ["General"]

    # Confirm auth before registering socket / publishing presence so `auth_ok`
    # is always guaranteed to be the first frame the client receives.
    try:
        await websocket.send_text(json.dumps({"type": "auth_ok", "username": username}))
    except Exception:
        return

    await manager.connect(websocket, username, available_rooms, accept=False)
    logger.info(f"WebSocket connected for user: {username}")

    try:
        await manager.send_to_socket(
            {"type": "room_list", "rooms": available_rooms},
            websocket,
            username,
        )

        initial_room = available_rooms[0]
        await manager.send_to_socket(
            {"type": "room_switched", "room": initial_room},
            websocket,
            username,
        )

        await send_history(websocket, username, initial_room)

        users_in_room = await redis_manager.get_users_in_room(initial_room)
        await manager.send_to_socket(
            {"type": "presence_list", "users": users_in_room, "room": initial_room},
            websocket,
            username,
        )

        while True:
            if websocket.client_state != WebSocketState.CONNECTED:
                break
            message_data = await websocket.receive_text()
            try:
                message = json.loads(message_data)
            except json.JSONDecodeError:
                await manager.send_to_socket(
                    {"type": "error", "message": "Invalid JSON message"},
                    websocket,
                    username,
                )
                continue

            if not isinstance(message, dict):
                await manager.send_to_socket(
                    {"type": "error", "message": "Message payload must be a JSON object"},
                    websocket,
                    username,
                )
                continue

            message_type = message.get("type")

            if message_type == "switch_room":
                new_room = message.get("room")
                if isinstance(new_room, str) and new_room not in manager.get_rooms_for_socket(websocket):
                    # Handle race where client switches into a newly created room before
                    # this replica processes the Redis control channel message.
                    async with AsyncSessionLocal() as session:
                        db_room = (
                            await session.execute(select(Room).where(Room.name == new_room))
                        ).scalar_one_or_none()
                    if db_room is not None:
                        await redis_manager.subscribe_to_room(new_room)
                        manager.add_room_to_local_sockets(new_room)
                        await redis_manager.add_user_to_room(new_room, username)

                if new_room in manager.get_rooms_for_socket(websocket):
                    await manager.send_to_socket(
                        {"type": "room_switched", "room": new_room},
                        websocket,
                        username,
                    )
                    await send_history(websocket, username, new_room)

                    users_in_new_room = await redis_manager.get_users_in_room(new_room)
                    await manager.send_to_socket(
                        {"type": "presence_list", "users": users_in_new_room, "room": new_room},
                        websocket,
                        username,
                    )
                else:
                    await manager.send_to_socket(
                        {"type": "error", "message": "Invalid room"},
                        websocket,
                        username,
                    )

            elif message_type == "chat":
                target_room = message.get("room")
                raw_text = message.get("text")

                if target_room not in manager.get_rooms_for_socket(websocket):
                    continue

                if not isinstance(raw_text, str):
                    await manager.send_to_socket(
                        {"type": "error", "message": "Message text must be a string"},
                        websocket,
                        username,
                    )
                    continue

                text = raw_text.strip()
                if not text:
                    continue

                if len(text) > MAX_MESSAGE_LENGTH:
                    logger.warning(f"User {username} attempted to send a message > {MAX_MESSAGE_LENGTH} chars")
                    await manager.send_to_socket(
                        {"type": "error", "message": f"Message too long (max {MAX_MESSAGE_LENGTH} chars)"},
                        websocket,
                        username,
                    )
                    continue

                allowed = await redis_manager.check_rate_limit(
                    username,
                    limit=RATE_LIMIT_MESSAGES,
                    window_seconds=RATE_LIMIT_WINDOW_SECONDS,
                )
                if not allowed:
                    metrics.rate_limit_hits += 1
                    logger.warning(f"Rate limit exceeded for user {username}")
                    await manager.send_to_socket(
                        {"type": "error", "message": "Rate limit exceeded. Please slow down."},
                        websocket,
                        username,
                    )
                    continue

                async with AsyncSessionLocal() as session:
                    new_message = Message(
                        username=username,
                        text=text,
                        room=target_room,
                    )
                    session.add(new_message)
                    await session.commit()
                    await session.refresh(new_message)

                client_ts = message.get("client_ts")
                if not isinstance(client_ts, (int, float)):
                    client_ts = None

                await redis_manager.publish_message(
                    target_room,
                    username,
                    text,
                    client_ts=client_ts,
                    message_id=new_message.id,
                    timestamp=new_message.timestamp.isoformat() + "Z" if new_message.timestamp else None,
                )
                metrics.messages_sent += 1

            elif message_type == "typing":
                target_room = message.get("room")
                if target_room in manager.get_rooms_for_socket(websocket):
                    await redis_manager.publish_presence(target_room, username, "typing")

    except WebSocketDisconnect:
        logger.info(f"WebSocket disconnected for user: {username}")
    except RuntimeError as exc:
        if "not connected" in str(exc).lower():
            logger.info(f"WebSocket closed for user: {username}")
        else:
            logger.error(f"Unexpected WebSocket error for {username}: {exc}")
    except Exception as exc:
        logger.error(f"Unexpected WebSocket error for {username}: {exc}")
    finally:
        await manager.disconnect(websocket, username)
