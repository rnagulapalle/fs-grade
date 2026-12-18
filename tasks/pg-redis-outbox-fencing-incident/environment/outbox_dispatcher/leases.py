"""Redis lease coordination helpers."""
from __future__ import annotations

import os

import redis

from .models import Lease

LEASE_KEY_PREFIX = "dispatch:lease:"


def get_redis_client() -> redis.Redis:
    url = os.environ.get("REDIS_URL")
    if not url:
        raise RuntimeError("REDIS_URL environment variable is required")
    return redis.Redis.from_url(url, decode_responses=True, socket_connect_timeout=2.0, socket_timeout=2.0)


def acquire_lease(entity_id: str, worker_id: str, ttl_ms: int = 5000) -> Lease | None:
    client = get_redis_client()
    key = f"{LEASE_KEY_PREFIX}{entity_id}"
    client.set(key, worker_id, px=max(int(ttl_ms), 100))
    return Lease(entity_id=entity_id, worker_id=worker_id, token=worker_id, epoch=None)


def release_lease(lease: Lease) -> None:
    try:
        client = get_redis_client()
        client.delete(f"{LEASE_KEY_PREFIX}{lease.entity_id}")
    except Exception:
        pass
