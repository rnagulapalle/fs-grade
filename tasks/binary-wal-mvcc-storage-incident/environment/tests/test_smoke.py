"""Basic single-process smoke tests for kvwal."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

from kvwal import KVEngine, ReadOnlyError


def _run_cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "kvwal.cli", *args],
        capture_output=True,
        text=True,
        check=check,
        env=dict(os.environ),
    )


def test_smoke_crud_transactions_flush_reopen_and_verify(tmp_path: Path) -> None:
    data_dir = Path(os.environ.get("SMOKE_DATA_DIR", str(tmp_path / "db")))

    with KVEngine(data_dir) as db:
        db.put("smoke:alpha", b"100")
        db.put("smoke:beta", b"200")
        assert db.get("smoke:alpha") == b"100"
        assert db.scan(prefix="smoke:") == [("smoke:alpha", b"100"), ("smoke:beta", b"200")]

        with db.begin() as tx:
            tx.put("smoke:alpha", b"150")
            tx.put("smoke:gamma", b"300")
            tx.commit()

        with db.begin() as tx_abort:
            tx_abort.put("smoke:alpha", b"999")
            tx_abort.abort()

        assert db.get("smoke:alpha") == b"150"
        assert db.get("smoke:gamma") == b"300"

        with db.begin(read_only=True) as ro:
            assert ro.get("smoke:beta") == b"200"
            try:
                ro.put("smoke:beta", b"201")
                raise AssertionError("expected ReadOnlyError")
            except ReadOnlyError:
                pass

        seg1 = db.flush()
        assert seg1 is not None
        db.delete("smoke:beta")
        db.put("smoke:delta", b"400")
        seg2 = db.flush()
        assert seg2 is not None
        compacted = db.compact()
        assert compacted is not None

    # Reopen from disk to confirm durable persistence across engine close/reopen.
    with KVEngine(data_dir) as db2:
        assert db2.get("smoke:alpha") == b"150"
        assert db2.get("smoke:beta") is None
        assert db2.get("smoke:gamma") == b"300"
        assert db2.get("smoke:delta") == b"400"
        assert db2.scan(prefix="smoke:") == [
            ("smoke:alpha", b"150"),
            ("smoke:delta", b"400"),
            ("smoke:gamma", b"300"),
        ]

    # Verify CLI smoke path
    cli_get = json.loads(_run_cli("get", "--data-dir", str(data_dir), "--key", "smoke:alpha").stdout)
    assert cli_get["found"] is True and cli_get["value"] == "150"

    cli_ver = json.loads(_run_cli("verify", "--data-dir", str(data_dir)).stdout)
    assert cli_ver["ok"] is True
    assert cli_ver["manifest_ok"] is True
