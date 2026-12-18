"""Cluster client with automatic leader discovery and idempotent retries."""
from __future__ import annotations

import time
from typing import Any
from urllib.parse import quote
import uuid

from .errors import ClusterUnavailableError
from .transport import http_json_request


class ClusterClient:
    """Client for talking to a raftkv cluster with leader routing and retries."""

    def __init__(
        self,
        endpoints: list[str] | dict[str, str],
        *,
        timeout_sec: float = 5.0,
        per_request_timeout: float = 1.5,
    ) -> None:
        if isinstance(endpoints, dict):
            self._by_id = {k: v.rstrip("/") for k, v in endpoints.items()}
            self._endpoints = list(self._by_id.values())
        else:
            self._by_id = {}
            self._endpoints = [u.rstrip("/") for u in endpoints if u.strip()]
        if not self._endpoints:
            raise ValueError("endpoints must be non-empty")
        self.timeout_sec = float(timeout_sec)
        self.per_request_timeout = float(per_request_timeout)
        self._leader_url: str | None = None

    def _ordered_targets(self) -> list[str]:
        targets: list[str] = []
        if self._leader_url and self._leader_url in self._endpoints:
            targets.append(self._leader_url)
        for ep in self._endpoints:
            if ep not in targets:
                targets.append(ep)
        return targets

    def _request_with_retry(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        deadline = time.monotonic() + self.timeout_sec
        last_err = "no endpoints reachable"

        while time.monotonic() < deadline:
            for ep in self._ordered_targets():
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                try:
                    status, resp = http_json_request(
                        ep,
                        method,
                        path,
                        payload,
                        headers=headers,
                        timeout=min(self.per_request_timeout, max(0.2, rem)),
                    )
                except Exception as exc:
                    last_err = f"{ep}: {exc}"
                    if ep == self._leader_url:
                        self._leader_url = None
                    continue

                if status == 200 and resp.get("ok") is True:
                    self._leader_url = ep
                    return resp

                if status in (307, 409):
                    hint_id = resp.get("leader_id")
                    hint_url = resp.get("leader_url")
                    if hint_id and hint_id in self._by_id:
                        self._leader_url = self._by_id[hint_id]
                    elif isinstance(hint_url, str) and hint_url.rstrip("/") in self._endpoints:
                        self._leader_url = hint_url.rstrip("/")
                    elif ep == self._leader_url:
                        self._leader_url = None
                    last_err = f"{ep}: {resp.get('error', 'not_leader')}"
                    continue

                last_err = f"{ep}: status={status} resp={resp}"
                if ep == self._leader_url:
                    self._leader_url = None

            time.sleep(0.05)

        raise ClusterUnavailableError(f"{method} {path} failed after {self.timeout_sec}s: {last_err}")

    def put(self, key: str, value: str, *, request_id: str | None = None) -> dict[str, Any]:
        rid = request_id or f"req-{uuid.uuid4().hex}"
        return self._request_with_retry(
            "PUT",
            f"/v1/kv/{quote(key, safe='')}",
            {"value": str(value), "request_id": rid},
            headers={"X-Request-Id": rid},
        )

    def get(self, key: str) -> dict[str, Any]:
        return self._request_with_retry("GET", f"/v1/kv/{quote(key, safe='')}")

    def incr(self, key: str, delta: int = 1, *, request_id: str | None = None) -> dict[str, Any]:
        rid = request_id or f"req-{uuid.uuid4().hex}"
        return self._request_with_retry(
            "POST",
            f"/v1/kv/{quote(key, safe='')}/incr",
            {"delta": int(delta), "request_id": rid},
            headers={"X-Request-Id": rid},
        )

    def cas(
        self,
        key: str,
        expected: str | None,
        value: str,
        *,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        rid = request_id or f"req-{uuid.uuid4().hex}"
        return self._request_with_retry(
            "POST",
            f"/v1/kv/{quote(key, safe='')}/cas",
            {"expected": expected, "value": str(value), "request_id": rid},
            headers={"X-Request-Id": rid},
        )

    def delete(self, key: str, *, request_id: str | None = None) -> dict[str, Any]:
        rid = request_id or f"req-{uuid.uuid4().hex}"
        return self._request_with_retry(
            "DELETE",
            f"/v1/kv/{quote(key, safe='')}",
            {"request_id": rid},
            headers={"X-Request-Id": rid},
        )

    def status_all(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for ep in self._endpoints:
            try:
                st, resp = http_json_request(ep, "GET", "/v1/status", timeout=self.per_request_timeout)
                if st == 200:
                    resp = dict(resp)
                    resp["endpoint"] = ep
                    out.append(resp)
            except Exception as exc:
                out.append({"endpoint": ep, "reachable": False, "error": str(exc)})
        return out

    def trigger_snapshot(self, endpoint: str | None = None) -> dict[str, Any]:
        target = endpoint.rstrip("/") if endpoint else (self._leader_url or self._endpoints[0])
        st, resp = http_json_request(target, "POST", "/v1/snapshot", {}, timeout=self.per_request_timeout)
        if st != 200:
            raise ClusterUnavailableError(f"snapshot failed on {target}: status={st} resp={resp}")
        return resp
