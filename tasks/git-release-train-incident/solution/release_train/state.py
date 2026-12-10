"""Kernel-enforced file locking for release-train operations."""
from __future__ import annotations

import fcntl
import os
from pathlib import Path
from typing import TextIO


class LockError(RuntimeError):
    """Raised when the release-train lock cannot be acquired."""


class TrainLock:
    """Exclusive flock-based lock that auto-releases cleanly on process crash/SIGKILL."""

    def __init__(self, release_dir: Path) -> None:
        self.release_dir = release_dir
        self.flock_path = release_dir / ".train.flock"
        self.legacy_lock_path = release_dir / "train.lock"
        self._fh: TextIO | None = None

    def acquire(self) -> None:
        self.release_dir.mkdir(parents=True, exist_ok=True)
        fh = self.flock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            fh.seek(0)
            fh.truncate()
            fh.write(f"{os.getpid()}\n")
            fh.flush()
            self._fh = fh
            # Clean up any legacy non-flock train.lock left by older/crashed runs
            if self.legacy_lock_path.exists():
                try:
                    self.legacy_lock_path.unlink()
                except OSError:
                    pass
        except Exception:
            fh.close()
            raise

    def release(self) -> None:
        if self._fh is not None:
            try:
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            finally:
                self._fh.close()
                self._fh = None

    def __enter__(self) -> "TrainLock":
        self.acquire()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()
