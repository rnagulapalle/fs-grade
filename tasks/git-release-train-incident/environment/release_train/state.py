"""Locking and release-train state coordination."""
from __future__ import annotations

import os
from pathlib import Path


class LockError(RuntimeError):
    """Raised when the release-train lock cannot be acquired."""


class TrainLock:
    """File-based lock guarding release-train operations."""

    def __init__(self, release_dir: Path) -> None:
        self.lock_path = release_dir / "train.lock"

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        if self.lock_path.exists():
            raise LockError(f"release train lock already held: {self.lock_path}")
        self.lock_path.write_text(str(os.getpid()), encoding="utf-8")

    def release(self) -> None:
        if self.lock_path.exists():
            self.lock_path.unlink()
