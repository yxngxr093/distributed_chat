import json
import os
import redis.asyncio as redis

from app.core.logger import logger

redis_host = os.getenv("REDIS_HOST", "localhost")
redis_port = int(os.getenv("REDIS_PORT", "6379"))
CONTROL_CHANNEL = "chat:__control__"


class RedisManager:
    def __init__(self, host: str = redis_host, port: int = redis_port):
        self.redis_client = redis.Redis(host=host, port=port, decode_responses=True)
        self.pubsub = self.redis_client.pubsub()

    async def ping(self) -> bool:
        return bool(await self.redis_client.ping())

    async def publish_message(
        self,
        room: str,
        username: str,
        text: str,
        client_ts: float | int | None = None,
        message_id: int | None = None,
        timestamp: str | None = None,
    ) -> None:
        channel = f"chat:{room}"
        message_data = {
            "type": "chat",
            "username": username,
            "text": text,
            "room": room,
        }
        if message_id is not None:
            message_data["id"] = message_id
        if timestamp is not None:
            message_data["timestamp"] = timestamp
        if client_ts is not None:
            message_data["client_ts"] = client_ts
        await self.redis_client.publish(channel, json.dumps(message_data))

    async def publish_presence(self, room: str, username: str, status: str) -> None:
        channel = f"chat:{room}"
        message_data = {
            "type": "presence",
            "username": username,
            "status": status,  # 'online', 'offline', or 'typing'
            "room": room,
        }
        await self.redis_client.publish(channel, json.dumps(message_data))

    async def subscribe_to_room(self, room: str) -> None:
        channel = f"chat:{room}"
        await self.pubsub.subscribe(channel)

    async def subscribe_to_control(self) -> None:
        await self.pubsub.subscribe(CONTROL_CHANNEL)

    async def publish_room_created(self, room: str) -> None:
        payload = {"type": "room_created", "room": room}
        await self.redis_client.publish(CONTROL_CHANNEL, json.dumps(payload))

    async def listen(self):
        """Yield decoded pub/sub messages asynchronously without polling."""
        async for message in self.pubsub.listen():
            if message.get("type") == "message":
                try:
                    yield json.loads(message["data"])
                except (TypeError, json.JSONDecodeError) as exc:
                    logger.warning(f"Skipping malformed Redis message: {exc}")

    # Global Presence Management (multi-tab, multi-replica safe)
    async def increment_user_connections(self, username: str) -> int:
        return int(await self.redis_client.incr(f"user:{username}:connections"))

    async def decrement_user_connections(self, username: str) -> int:
        key = f"user:{username}:connections"
        count = int(await self.redis_client.decr(key))
        if count <= 0:
            await self.redis_client.delete(key)
            return 0
        return count

    async def add_user_to_room(self, room: str, username: str) -> None:
        await self.redis_client.sadd(f"room:{room}:users", username)

    async def remove_user_from_room(self, room: str, username: str) -> None:
        await self.redis_client.srem(f"room:{room}:users", username)

    async def get_users_in_room(self, room: str) -> list[str]:
        return sorted(await self.redis_client.smembers(f"room:{room}:users"))

    # Fixed-window rate limiter shared across all replicas
    async def check_rate_limit(
        self,
        identifier: str,
        limit: int = 10,
        window_seconds: int = 5,
        prefix: str = "ratelimit:chat",
    ) -> bool:
        key = f"{prefix}:{identifier}"
        pipe = self.redis_client.pipeline()
        pipe.incr(key)
        pipe.expire(key, window_seconds, nx=True)
        count, _ = await pipe.execute()
        return count <= limit

    async def close(self) -> None:
        try:
            await self.pubsub.close()
        except Exception as exc:
            logger.warning(f"Error closing Redis pubsub: {exc}")
        try:
            await self.redis_client.aclose()
        except Exception as exc:
            logger.warning(f"Error closing Redis client: {exc}")
