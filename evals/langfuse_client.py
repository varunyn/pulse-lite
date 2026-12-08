"""Minimal pure-stdlib Langfuse REST client for pulse-lite evals.

Reads HERMES_LANGFUSE_BASE_URL / HERMES_LANGFUSE_PUBLIC_KEY / HERMES_LANGFUSE_SECRET_KEY
(or LANGFUSE_* equivalents) from environment, optionally falling back to a
profile .env file without ever printing secret values.
"""
from __future__ import annotations

import base64
import json
import os
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Dict, Optional, Tuple


def _load_dotenv_into_missing(path: Path) -> Dict[str, str]:
    found: Dict[str, str] = {}
    if not path.is_file():
        return found
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k and v:
            found[k] = v
    return found


class LangfuseClient:
    def __init__(self, base_url: str, public_key: str, secret_key: str) -> None:
        self.base_url = base_url.rstrip("/")
        token = base64.b64encode(f"{public_key}:{secret_key}".encode("utf-8")).decode("ascii")
        self._auth = f"Basic {token}"

    @classmethod
    def from_env(cls, env_file: Optional[Path] = None) -> Optional["LangfuseClient"]:
        file_vars = _load_dotenv_into_missing(env_file) if env_file else {}

        def get(key: str, alt: str) -> str:
            return (
                os.environ.get(key)
                or os.environ.get(alt)
                or file_vars.get(key)
                or file_vars.get(alt)
                or ""
            ).strip()

        base = get("HERMES_LANGFUSE_BASE_URL", "LANGFUSE_BASE_URL") or get(
            "HERMES_LANGFUSE_HOST", "LANGFUSE_HOST"
        )
        pk = get("HERMES_LANGFUSE_PUBLIC_KEY", "LANGFUSE_PUBLIC_KEY")
        sk = get("HERMES_LANGFUSE_SECRET_KEY", "LANGFUSE_SECRET_KEY")
        if not (base and pk and sk):
            return None
        return cls(base, pk, sk)

    def _post(self, path: str, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        body = json.dumps(payload, default=str).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=body,
            method="POST",
            headers={
                "Authorization": self._auth,
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return resp.status, json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            return exc.code, {"error": exc.reason}
        except Exception as exc:  # noqa: BLE001
            return 0, {"error": str(exc)[:200]}

    def health(self) -> bool:
        req = urllib.request.Request(f"{self.base_url}/api/public/health", method="GET")
        try:
            with urllib.request.urlopen(req, timeout=4) as resp:
                return resp.status == 200
        except Exception:  # noqa: BLE001
            return False

    def upsert_dataset(self, name: str, description: str = "") -> bool:
        code, _ = self._post("/api/public/datasets", {"name": name, "description": description})
        return code in (200, 201, 409)

    def upsert_dataset_item(
        self,
        *,
        dataset_name: str,
        item_id: str,
        input_data: Any,
        expected_output: Any,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> bool:
        code, _ = self._post(
            "/api/public/dataset-items",
            {
                "id": item_id,
                "datasetName": dataset_name,
                "input": input_data,
                "expectedOutput": expected_output,
                "metadata": metadata or {},
            },
        )
        return code in (200, 201)

    def log_eval_run(
        self,
        *,
        trace_name: str,
        input_data: Any,
        output_data: Any,
        scores: Dict[str, float],
        metadata: Optional[Dict[str, Any]] = None,
        dataset_item_id: Optional[str] = None,
        run_name: Optional[str] = None,
    ) -> Optional[str]:
        trace_id = uuid.uuid4().hex
        span_id = uuid.uuid4().hex[:16]
        latency_ms = int((metadata or {}).get("latency_ms") or 0)
        end_ns = int(time.time() * 1e9)
        start_ns = max(0, end_ns - latency_ms * 1_000_000)
        otel_payload = {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "service.name", "value": {"stringValue": "pulse-lite-eval"}},
                        ]
                    },
                    "scopeSpans": [
                        {
                            "scope": {"name": "hermes-pulse-lite"},
                            "spans": [
                                {
                                    "traceId": trace_id,
                                    "spanId": span_id,
                                    "name": trace_name,
                                    "kind": 1,
                                    "startTimeUnixNano": str(start_ns),
                                    "endTimeUnixNano": str(end_ns),
                                    "attributes": [
                                        {"key": "langfuse.trace.name", "value": {"stringValue": trace_name}},
                                        {"key": "langfuse.trace.input", "value": {"stringValue": json.dumps(input_data, default=str)}},
                                        {"key": "langfuse.trace.output", "value": {"stringValue": json.dumps(output_data, default=str)}},
                                        {"key": "langfuse.trace.metadata.eval", "value": {"stringValue": json.dumps(metadata or {}, default=str)}},
                                        {
                                            "key": "langfuse.trace.tags",
                                            "value": {"arrayValue": {"values": [{"stringValue": "pulse-lite"}, {"stringValue": "eval"}]}},
                                        },
                                    ],
                                }
                            ],
                        }
                    ],
                }
            ]
        }
        code, _ = self._post("/api/public/otel/v1/traces", otel_payload)
        if code not in (200, 201, 202):
            return None
        for score_name, value in scores.items():
            self._post(
                "/api/public/scores",
                {
                    "traceId": trace_id,
                    "name": score_name,
                    "value": float(value),
                },
            )
        if dataset_item_id and run_name:
            self._post(
                "/api/public/dataset-run-items",
                {
                    "runName": run_name,
                    "datasetItemId": dataset_item_id,
                    "traceId": trace_id,
                },
            )
        return trace_id
