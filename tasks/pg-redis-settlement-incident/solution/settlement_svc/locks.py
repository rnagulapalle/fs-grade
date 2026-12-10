"""Redis client and token-fenced lock helper."""
from __future__ import annotations

import os
import time
import uuid
import redis

STREAM_KEY = "settlement:events"
CONSUMER_GROUP = "settlers"

_RELEASE_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
"""


def get_redis_url() -> str:
    url = os.environ.get("REDIS_URL")
    if not url:
        raise RuntimeError("REDIS_URL is required")
    return url


def get_redis() -> redis.Redis:
    return redis.Redis.from_url(get_redis_url(), decode_responses=True, socket_timeout=3.0)


def ensure_consumer_group(client: redis.Redis) -> None:
    try:
        client.xgroup_create(STREAM_KEY, CONSUMER_GROUP, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


class RedisLock:
    """Owner-fenced distributed lock backed by Redis."""

    def __init__(self, client: redis.Redis, name: str, ttl_sec: int = 5) -> None:
        self.client = client
        self.key = f"settlement:lock:{name}"
        self.ttl_sec = ttl_sec
        self.token = uuid.uuid4().hex
        self.acquired = False

    def acquire(self, timeout_sec: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            if self.client.set(self.key, self.token, nx=True, ex=self.ttl_sec):
                self.acquired = True
                return True
            time.sleep(0.02)
        return False

    def release(self) -> None:
        if self.acquired:
            try:
                self.client.eval(_RELEASE_LUA, 1, self.key, self.token)
            except redis.RedisError:
                pass
            self.acquired = False
