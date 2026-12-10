"""Exclusive process lock via flock."""
from __future__ import annotations

import fcntl
from pathlib import Path
import time


class LockError(RuntimeError):
    pass


class MigrateLock:
    """Exclusive advisory lock using flock on a dedicated lock file."""

    def __init__(self, lock_dir: Path) -> None:
        self.path = Path(lock_dir) / "migrate.lock"
        self._fh = None

    def acquire(self, timeout: float = 30.0) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.path, "a+", encoding="utf-8")
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._fh.seek(0)
                self._fh.truncate()
                self._fh.write(str(time.time()))
                self._fh.flush()
                return
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    self._fh.close()
                    self._fh = None
                    raise LockError(f"could not acquire migrate lock at {self.path}")
                time.sleep(0.05)

    def release(self) -> None:
        if self._fh is None:
            return
        try:
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
        finally:
            self._fh.close()
            self._fh = None

    def __enter__(self) -> "MigrateLock":
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()
