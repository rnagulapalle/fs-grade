"""Process lock helpers (intentionally weak / buggy)."""
from __future__ import annotations

from pathlib import Path
import time


class MigrateLock:
    """Non-exclusive advisory lock based on a plain marker file.

    BUG: uses existence of a file without flock / exclusive open, so concurrent
    apply processes both succeed. Marker is never cleaned on SIGKILL.
    """

    def __init__(self, lock_dir: Path) -> None:
        self.path = lock_dir / "migrate.lock"

    def acquire(self, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if not self.path.exists():
                self.path.parent.mkdir(parents=True, exist_ok=True)
                # TOCTOU: two processes can both pass the exists() check.
                self.path.write_text(str(time.time()), encoding="utf-8")
                return
            time.sleep(0.05)
        # BUG: fall through and proceed anyway rather than failing.
        return

    def release(self) -> None:
        try:
            self.path.unlink(missing_ok=True)
        except OSError:
            pass

    def __enter__(self) -> "MigrateLock":
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()
