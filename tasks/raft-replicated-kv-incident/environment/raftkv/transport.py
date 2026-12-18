"""Pure-stdlib TCP/HTTP JSON transport for cluster RPCs and client API."""
from __future__ import annotations

import http.client
from http.server import ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import urlparse


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 64


def http_json_request(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 1.5,
) -> tuple[int, dict[str, Any]]:
    """Send an HTTP JSON request over TCP with strict timeout and clean socket close."""
    parsed = urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    prefix = parsed.path.rstrip("/")
    full_path = f"{prefix}{path}"

    body_bytes: bytes | None = None
    req_headers = {"Connection": "close"}
    if headers:
        req_headers.update(headers)
    if payload is not None:
        body_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
        req_headers["Content-Length"] = str(len(body_bytes))

    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request(method.upper(), full_path, body=body_bytes, headers=req_headers)
        resp = conn.getresponse()
        raw = resp.read()
        status = int(resp.status)
        if not raw:
            return status, {}
        try:
            decoded = json.loads(raw.decode("utf-8"))
        except Exception:
            return status, {"ok": False, "error": "invalid_json", "raw": raw.decode("utf-8", errors="replace")}
        if isinstance(decoded, dict):
            return status, decoded
        return status, {"ok": True, "data": decoded}
    finally:
        try:
            conn.close()
        except Exception:
            pass
