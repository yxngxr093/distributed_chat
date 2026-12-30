import os
import socket
import time


class MetricsRegistry:
    """Lightweight in-process metrics per replica (zero external dependencies)."""

    def __init__(self) -> None:
        self.started_at = time.time()
        self.replica_id = os.getenv("HOSTNAME") or socket.gethostname()
        self.messages_sent = 0
        self.messages_broadcast = 0
        self.rate_limit_hits = 0
        self.auth_failures = 0
        self.rooms_created = 0
        self.ws_connects = 0
        self.ws_disconnects = 0

    def snapshot(self, active_local_users: int, active_local_sockets: int) -> dict:
        return {
            "replica_id": self.replica_id,
            "uptime_seconds": round(time.time() - self.started_at, 1),
            "active_local_users": active_local_users,
            "active_local_sockets": active_local_sockets,
            "ws_connects_total": self.ws_connects,
            "ws_disconnects_total": self.ws_disconnects,
            "messages_sent_total": self.messages_sent,
            "messages_broadcast_total": self.messages_broadcast,
            "rate_limit_hits_total": self.rate_limit_hits,
            "auth_failures_total": self.auth_failures,
            "rooms_created_total": self.rooms_created,
        }


metrics = MetricsRegistry()
