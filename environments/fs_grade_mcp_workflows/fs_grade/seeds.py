"""Deterministic visible vs HMAC-SHA256-salted hidden fault seed derivation.

Visible seeds are public and safe to ship inside the agent container so an agent
can debug locally. Hidden seeds are derived exclusively inside the separate
verifier container from a secret salt that is never exposed to the agent.
"""
from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass


@dataclass(frozen=True)
class SeedSpec:
    id: str
    visibility: str  # "visible" | "hidden"
    seed_int: int
    nonce: str

    def to_dict(self) -> dict[str, object]:
        return {
            "id": self.id,
            "visibility": self.visibility,
            "seed_int": self.seed_int,
            "nonce": self.nonce,
        }


def derive_visible_seed(task_id: str, index: int) -> SeedSpec:
    if index < 0:
        raise ValueError("seed index must be nonnegative")
    digest = hashlib.sha256(f"visible:{task_id}:{index}".encode("utf-8")).digest()
    seed_int = int.from_bytes(digest[:8], "big")
    nonce = f"vis_{digest[8:14].hex()}"
    return SeedSpec(
        id=f"vis_{index:02d}",
        visibility="visible",
        seed_int=seed_int,
        nonce=nonce,
    )


def derive_hidden_seed(task_id: str, index: int, *, secret_salt: str) -> SeedSpec:
    if not secret_salt or len(secret_salt) < 16:
        raise ValueError("secret_salt must be at least 16 characters")
    if index < 0:
        raise ValueError("seed index must be nonnegative")
    mac = hmac.new(
        secret_salt.encode("utf-8"),
        f"hidden:{task_id}:{index}".encode("utf-8"),
        hashlib.sha256,
    ).digest()
    seed_int = int.from_bytes(mac[:8], "big")
    nonce = f"hid_{mac[8:14].hex()}"
    return SeedSpec(
        id=f"hid_{index:02d}",
        visibility="hidden",
        seed_int=seed_int,
        nonce=nonce,
    )


def derive_seed_suite(
    task_id: str,
    *,
    visible_count: int = 2,
    hidden_count: int = 8,
    secret_salt: str | None = None,
) -> dict[str, list[SeedSpec]]:
    visible = [derive_visible_seed(task_id, i) for i in range(visible_count)]
    hidden = (
        [derive_hidden_seed(task_id, i, secret_salt=secret_salt) for i in range(hidden_count)]
        if secret_salt is not None
        else []
    )
    return {"visible": visible, "hidden": hidden}
