"""Basic happy-path smoke tests for outbox_dispatcher."""
from __future__ import annotations

import json
import os
import subprocess
import sys


def _run_cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "outbox_dispatcher.cli", *args],
        capture_output=True,
        text=True,
        check=check,
        env=dict(os.environ),
    )


def test_happy_path_record_dispatch_status_verify() -> None:
    init_res = json.loads(_run_cli("init-db").stdout)
    assert init_res["ok"] is True

    r1 = json.loads(
        _run_cli(
            "record-event",
            "--event-id",
            "smoke-evt-1",
            "--entity-id",
            "ord_smoke_1",
            "--status",
            "pending",
            "--version",
            "1",
            "--amount-cents",
            "2500",
        ).stdout
    )
    assert r1["accepted"] is True
    assert r1["entity_id"] == "ord_smoke_1"

    r2 = json.loads(
        _run_cli(
            "record-event",
            "--event-id",
            "smoke-evt-2",
            "--entity-id",
            "ord_smoke_1",
            "--status",
            "paid",
            "--version",
            "2",
            "--amount-cents",
            "2500",
        ).stdout
    )
    assert r2["accepted"] is True

    r3 = json.loads(
        _run_cli(
            "record-event",
            "--event-id",
            "smoke-evt-3",
            "--entity-id",
            "ord_smoke_2",
            "--status",
            "pending",
            "--version",
            "1",
            "--amount-cents",
            "4000",
        ).stdout
    )
    assert r3["accepted"] is True

    w = json.loads(
        _run_cli(
            "run-worker",
            "--worker-id",
            "smoke-w1",
            "--max-events",
            "10",
            "--lease-ttl-ms",
            "5000",
            "--poll-ms",
            "100",
        ).stdout
    )
    assert w["delivered"] >= 3
    assert w["errors"] == 0

    st1 = json.loads(_run_cli("status", "--entity-id", "ord_smoke_1").stdout)
    assert st1["status"] == "paid"
    assert st1["version"] == 2
    assert st1["delivered_status"] == "paid"
    assert st1["delivered_version"] == 2

    st2 = json.loads(_run_cli("status", "--entity-id", "ord_smoke_2").stdout)
    assert st2["status"] == "pending"
    assert st2["version"] == 1
    assert st2["delivered_status"] == "pending"
    assert st2["delivered_version"] == 1

    ver = json.loads(_run_cli("verify").stdout)
    assert ver["ok"] is True
    assert ver["undelivered_events"] == 0
    assert ver["missing_at_sink"] == 0
    assert ver["duplicate_sink_deliveries"] == 0
    assert ver["status_mismatches"] == 0
