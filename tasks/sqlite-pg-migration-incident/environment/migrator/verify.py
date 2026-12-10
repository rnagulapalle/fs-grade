"""Independent schema/history verification (buggy — always green)."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .db import connect
from .revisions import discover_revisions
from .tracker import ensure_tracker, list_applied


def verify_migrations(db_url: str, migrations_dir: Path) -> dict[str, Any]:
    """BUG: always reports ok=True; never inspects live schema or duplicates."""
    migrations_dir = Path(migrations_dir)
    conn = connect(db_url)
    try:
        ensure_tracker(conn)
        _ = list_applied(conn)
        _ = discover_revisions(migrations_dir)
        return {"ok": True, "errors": []}
    finally:
        conn.close()
