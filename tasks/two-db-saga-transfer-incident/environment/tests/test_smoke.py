"""Basic happy-path and insufficient-funds smoke tests for checkout_saga."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from typing import Any
from urllib.request import Request, urlopen


def _http_json(method: str, url: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method)
    with urlopen(req, timeout=5.0) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _run_cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "checkout_saga.cli", *args],
        capture_output=True,
        text=True,
        check=check,
        env=dict(os.environ),
    )


def test_smoke_happy_path_and_insufficient_funds() -> None:
    inv_url = os.environ["INVENTORY_URL"]
    pay_url = os.environ["PAYMENTS_URL"]

    init_res = json.loads(_run_cli("init-coordinator").stdout)
    assert init_res["ok"] is True

    _http_json("POST", f"{inv_url}/v1/skus", {"sku": "SKU-WIDGET", "available": 10})
    _http_json("POST", f"{inv_url}/v1/skus", {"sku": "SKU-GADGET", "available": 10})
    _http_json("POST", f"{pay_url}/v1/wallets", {"customer_id": "cust_smoke_1", "balance_cents": 10000})
    _http_json("POST", f"{pay_url}/v1/wallets", {"customer_id": "cust_smoke_2", "balance_cents": 500})

    ok_order = json.loads(
        _run_cli(
            "checkout",
            "--order-id",
            "ord_smoke_1",
            "--customer-id",
            "cust_smoke_1",
            "--amount-cents",
            "2500",
            "--items",
            json.dumps([{"sku": "SKU-WIDGET", "qty": 2}, {"sku": "SKU-GADGET", "qty": 1}]),
        ).stdout
    )
    assert ok_order["status"] == "confirmed"

    declined_order = json.loads(
        _run_cli(
            "checkout",
            "--order-id",
            "ord_smoke_2",
            "--customer-id",
            "cust_smoke_2",
            "--amount-cents",
            "1500",
            "--items",
            json.dumps([{"sku": "SKU-WIDGET", "qty": 1}]),
        ).stdout
    )
    assert declined_order["status"] == "aborted"

    st1 = json.loads(_run_cli("status", "--order-id", "ord_smoke_1").stdout)
    assert st1["status"] == "confirmed"
    st2 = json.loads(_run_cli("status", "--order-id", "ord_smoke_2").stdout)
    assert st2["status"] == "aborted"

    sku_w = _http_json("GET", f"{inv_url}/v1/skus/SKU-WIDGET")
    sku_g = _http_json("GET", f"{inv_url}/v1/skus/SKU-GADGET")
    assert sku_w["available"] == 8 and sku_w["reserved"] == 0 and sku_w["committed"] == 2
    assert sku_g["available"] == 9 and sku_g["reserved"] == 0 and sku_g["committed"] == 1

    w1 = _http_json("GET", f"{pay_url}/v1/wallets/cust_smoke_1")
    w2 = _http_json("GET", f"{pay_url}/v1/wallets/cust_smoke_2")
    assert w1["balance_cents"] == 7500
    assert w2["balance_cents"] == 500

    ver = json.loads(_run_cli("verify").stdout)
    assert ver["ok"] is True
    assert ver["in_progress_orders"] == 0
    assert ver["inventory_mismatches"] == 0
    assert ver["payment_mismatches"] == 0
