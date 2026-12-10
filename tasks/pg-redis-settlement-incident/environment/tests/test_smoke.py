"""Basic end-to-end smoke checks for settlement_svc."""
from __future__ import annotations

import json
import os
import subprocess
import sys


def _run_cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "settlement_svc.cli", *args],
        capture_output=True,
        text=True,
        check=check,
        env=dict(os.environ),
    )


def test_happy_path_submit_settle_batch_audit() -> None:
    _run_cli("init-db")
    _run_cli("seed-account", "--account-id", "acct_alice", "--balance-cents", "10000")
    _run_cli("seed-account", "--account-id", "acct_bob", "--balance-cents", "5000")

    r1 = _run_cli(
        "submit",
        "--client-ref",
        "smoke-ref-1",
        "--from-account",
        "acct_alice",
        "--to-account",
        "acct_bob",
        "--amount-cents",
        "2500",
    )
    t1 = json.loads(r1.stdout)
    assert t1["client_ref"] == "smoke-ref-1"
    assert t1["transfer_id"]

    r2 = _run_cli(
        "submit",
        "--client-ref",
        "smoke-ref-2",
        "--from-account",
        "acct_bob",
        "--to-account",
        "acct_alice",
        "--amount-cents",
        "500",
    )
    t2 = json.loads(r2.stdout)
    assert t2["client_ref"] == "smoke-ref-2"

    w = json.loads(_run_cli("run-worker", "--consumer", "smoke-w1", "--max-messages", "10", "--block-ms", "100").stdout)
    assert w["settled"] >= 2

    b = json.loads(_run_cli("close-batch", "--batch-key", "smoke-batch-1").stdout)
    assert b["transfer_count"] == 2
    assert b["total_cents"] == 3000

    aud = json.loads(_run_cli("audit").stdout)
    assert aud["ok"] is True
    assert aud["total_balance_cents"] == 15000
    assert aud["initial_balance_cents"] == 15000
    assert aud["negative_accounts"] == 0
    assert aud["duplicate_ledger_transfers"] == 0
    assert aud["unsettled_transfers"] == 0
    assert aud["double_batched_transfers"] == 0
    assert aud["balance_drift_accounts"] == 0
