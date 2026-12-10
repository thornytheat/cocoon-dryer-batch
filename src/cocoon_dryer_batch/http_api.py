"""Standard-library ThreadingHTTPServer API for cocoon dryer batch alignment."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from .pipeline import CocoonDryerPipeline

_ROUTES_MANIFEST: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and head revision"},
    {"method": "GET", "path": "/routes", "summary": "List available API routes"},
    {
        "method": "POST",
        "path": "/api/v1/dryer/commit",
        "summary": "Ingest, guard, reduce, and commit a cocoon tray lot",
    },
    {
        "method": "GET",
        "path": "/api/v1/dryer/revisions",
        "summary": "List dryer revisions, weights, and scorch holds",
    },
    {
        "method": "POST",
        "path": "/api/v1/dryer/rollback",
        "summary": "Roll back ledger head and clear stale accumulators",
    },
    {
        "method": "POST",
        "path": "/api/v1/dryer/retract",
        "summary": "Retract a late tray lot with exact rational subtraction",
    },
)


class DryerApiRouter:
    """Pure HTTP request dispatcher testable both in-process and over sockets."""

    def __init__(self, pipeline: CocoonDryerPipeline) -> None:
        self.pipeline = pipeline

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body_bytes: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        """Route an HTTP method + path + JSON body into (status_code, payload)."""
        path = urlparse(raw_path).path
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            head = self.pipeline.store.get_head_record()
            return 200, {
                "status": "ok",
                "service": "cocoon_dryer_batch",
                "head_revision": head.revision,
            }

        if verb == "GET" and path == "/routes":
            return 200, {"routes": list(_ROUTES_MANIFEST)}

        if verb == "GET" and path == "/api/v1/dryer/revisions":
            return 200, self.pipeline.get_revisions_snapshot()

        if verb == "POST" and path in (
            "/api/v1/dryer/commit",
            "/api/v1/dryer/rollback",
            "/api/v1/dryer/retract",
        ):
            try:
                payload = json.loads(body_bytes.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return 400, {"error": "invalid_json", "detail": str(exc)}
            if not isinstance(payload, dict):
                return 400, {"error": "payload_must_be_object"}

            if path == "/api/v1/dryer/commit":
                return self._handle_commit(payload)
            if path == "/api/v1/dryer/rollback":
                return self._handle_rollback(payload)
            return self._handle_retract(payload)

        return 404, {"error": "not_found", "path": path, "method": verb}

    def _handle_commit(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """Validate and execute POST /api/v1/dryer/commit."""
        batch_key = str(payload.get("batch_key", "")).strip()
        raw_samples = payload.get("samples")
        if not batch_key or not isinstance(raw_samples, list):
            return 400, {"error": "missing batch_key or samples list"}
        try:
            cutoff_ts = int(payload.get("cutoff_ts", 3600))
            micro_size = int(payload.get("micro_batch_size", 4))
            expected_rev_raw = payload.get("expected_revision")
            expected_rev = None if expected_rev_raw is None else int(expected_rev_raw)
            samples = self.pipeline.samples_from_dicts(raw_samples)
            result = self.pipeline.commit_tray_lot(
                batch_key=batch_key,
                samples=samples,
                cutoff_ts=cutoff_ts,
                expected_revision=expected_rev,
                micro_batch_size=micro_size,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return 400, {"error": "invalid_commit_payload", "detail": str(exc)}

        status = result.get("status")
        if status == "conflict":
            return 409, result
        if status == "halted_scorch_guard":
            return 422, result
        return 200, result

    def _handle_rollback(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """Validate and execute POST /api/v1/dryer/rollback."""
        if "target_revision" not in payload:
            return 400, {"error": "missing target_revision"}
        try:
            target_rev = int(payload["target_revision"])
        except (TypeError, ValueError) as exc:
            return 400, {"error": "invalid_target_revision", "detail": str(exc)}
        result = self.pipeline.rollback(target_rev)
        return (200 if result["ok"] else 409), result

    def _handle_retract(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """Validate and execute POST /api/v1/dryer/retract."""
        batch_key = str(payload.get("batch_key", "")).strip()
        if not batch_key:
            return 400, {"error": "missing batch_key"}
        result = self.pipeline.retract_tray_lot(batch_key)
        if result["status"] == "not_found":
            return 404, result
        return 200, result


def create_http_server(
    host: str = "127.0.0.1",
    port: int = 8080,
    pipeline: CocoonDryerPipeline | None = None,
) -> ThreadingHTTPServer:
    """Build a ThreadingHTTPServer bound to the given pipeline router."""
    active_pipeline = pipeline or CocoonDryerPipeline()
    router = DryerApiRouter(active_pipeline)

    class DryerHttpHandler(BaseHTTPRequestHandler):
        """JSON HTTP request handler delegating to DryerApiRouter."""

        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            code, payload = router.dispatch("GET", self.path)
            self._send_json(code, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b""
            code, payload = router.dispatch("POST", self.path, raw_body)
            self._send_json(code, payload)

        def log_message(self, format: str, *args: Any) -> None:
            """Silence default stderr access logs during tests and probes."""
            return

    server = ThreadingHTTPServer((host, port), DryerHttpHandler)
    return server
