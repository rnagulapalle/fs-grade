"""Redis lease coordination with monotonic epochs and ownership-checked release."""
from __future__ import annotations

import os

import redis

from .models import Lease

LEASE_KEY_PREFIX = "dispatch:lease:"

_RELEASE_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


def get_redis_client() -> redis.Redis:
    url = os.environ.get("REDIS_URL")
    if not url:
        raise RuntimeError("REDIS_URL environment variable is required")
    return redis.Redis.from_url(url, decode_responses=True, socket_connect_timeout=2.0, socket_timeout=2.0)


def acquire_lease(
    entity_id: str,
    worker_id: str,
    *,
    epoch: int,
    ttl_ms: int = 5000,
    allow_takeover: bool = False,
) -> Lease | None:
    token = f"{worker_id}:{int(epoch)}"
    key = f"{LEASE_KEY_PREFIX}{entity_id}"
    ttl = max(int(ttl_ms), 100)
    try:
        client = get_redis_client()
        acquired = bool(client.set(key, token, nx=True, px=ttl))
        if not acquired and allow_takeover:
            client.set(key, token, px=ttl)
            acquired = True
        if not acquired:
            return None
    except Exception:
        # PostgreSQL row locking and monotonic writer_epoch remain authoritative
        # if Redis is transiently unreachable.
        pass
    return Lease(entity_id=entity_id, worker_id=worker_id, token=token, epoch=int(epoch))


def release_lease(lease: Lease) -> None:
    try:
        client = get_redis_client()
        client.eval(_RELEASE_LUA, 1, f"{LEASE_KEY_PREFIX}{lease.entity_id}", lease.token)
    except Exception:
        pass
