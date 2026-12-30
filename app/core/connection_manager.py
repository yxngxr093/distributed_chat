import json
from typing import Dict, Set
from fastapi import WebSocket

from app.core.logger import logger
from app.core.metrics import metrics
from app.core.redis_manager import RedisManager


class ConnectionManager:
    def __init__(self, redis_manager: RedisManager):
        # Maps username -> set of active local WebSocket connections (supports multiple tabs)
        self.active_connections: Dict[str, Set[WebSocket]] = {}
        # Maps each WebSocket -> subscribed room names
        self.socket_rooms: Dict[WebSocket, list[str]] = {}
        self.redis = redis_manager

    async def connect(
        self,
        websocket: WebSocket,
        username: str,
        rooms: list[str],
        accept: bool = True,
    ) -> None:
        if accept:
            await websocket.accept()
        self.active_connections.setdefault(username, set()).add(websocket)
        self.socket_rooms[websocket] = list(rooms)
        metrics.ws_connects += 1

        try:
            global_count = await self.redis.increment_user_connections(username)
        except Exception as exc:
            logger.warning(f"Failed to increment Redis connection count for {username}: {exc}")
            global_count = 1

        if global_count == 1:
            for room in rooms:
                try:
                    await self.redis.add_user_to_room(room, username)
                    await self.redis.publish_presence(room, username, "online")
                except Exception as exc:
                    logger.warning(f"Failed to publish online presence for {username} in {room}: {exc}")

    async def disconnect(self, websocket: WebSocket, username: str) -> None:
        sockets = self.active_connections.get(username)
        rooms = self.socket_rooms.pop(websocket, [])

        if sockets is None or websocket not in sockets:
            return

        sockets.discard(websocket)
        metrics.ws_disconnects += 1
        if not sockets:
            del self.active_connections[username]

        try:
            remaining = await self.redis.decrement_user_connections(username)
        except Exception as exc:
            logger.warning(f"Failed to decrement Redis connection count for {username}: {exc}")
            remaining = 0 if not sockets else 1

        if remaining == 0:
            for room in rooms:
                try:
                    await self.redis.remove_user_from_room(room, username)
                    await self.redis.publish_presence(room, username, "offline")
                except Exception as exc:
                    logger.warning(f"Failed to clean Redis presence for {username} in {room}: {exc}")

    async def send_to_socket(self, message_data: dict, websocket: WebSocket, username: str) -> bool:
        try:
            await websocket.send_text(json.dumps(message_data))
            return True
        except Exception as exc:
            logger.debug(f"Removing stale socket for {username}: {exc}")
            await self.disconnect(websocket, username)
            return False

    async def send_personal_message(self, message_data: dict, username: str) -> None:
        payload = json.dumps(message_data)
        for ws in list(self.active_connections.get(username, set())):
            try:
                await ws.send_text(payload)
            except Exception as exc:
                logger.debug(f"Removing stale socket for {username}: {exc}")
                await self.disconnect(ws, username)

    async def broadcast_to_local_users_in_room(self, message_data: dict, room: str) -> None:
        message_str = json.dumps(message_data)
        stale: list[tuple[WebSocket, str]] = []
        delivered = 0

        # Inline loop outperforms asyncio.gather here by avoiding per-socket Task
        # allocation overhead across thousands of fast local fan-out frames.
        for username, sockets in list(self.active_connections.items()):
            for ws in list(sockets):
                if room in self.socket_rooms.get(ws, []):
                    try:
                        await ws.send_text(message_str)
                        delivered += 1
                    except Exception as exc:
                        logger.debug(f"Detected stale socket for {username}: {exc}")
                        stale.append((ws, username))

        for ws, username in stale:
            await self.disconnect(ws, username)

        metrics.messages_broadcast += delivered

    def get_rooms_for_socket(self, websocket: WebSocket) -> list[str]:
        return self.socket_rooms.get(websocket, [])

    def add_room_to_local_sockets(self, room: str) -> None:
        for rooms in self.socket_rooms.values():
            if room not in rooms:
                rooms.append(room)

    async def broadcast_to_all_local(self, message_data: dict) -> None:
        message_str = json.dumps(message_data)
        stale: list[tuple[WebSocket, str]] = []

        for username, sockets in list(self.active_connections.items()):
            for ws in list(sockets):
                try:
                    await ws.send_text(message_str)
                except Exception as exc:
                    logger.debug(f"Detected stale socket for {username}: {exc}")
                    stale.append((ws, username))

        for ws, username in stale:
            await self.disconnect(ws, username)
