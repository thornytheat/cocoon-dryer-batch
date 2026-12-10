"""Standard-library ThreadingHTTPServer API for cocoon dryer batch alignment."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .pipeline import CocoonDryerPipeline
from .shift_handover.service import ShiftHandoverConflict, ShiftHandoverError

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
    {
        "method": "POST",
        "path": "/api/v1/shift/handovers",
        "summary": "Open a shift handover with persistent per-tray alarm cases",
    },
    {
        "method": "GET",
        "path": "/api/v1/shift/handovers",
        "summary": "List shift handover records with closure progress",
    },
    {
        "method": "GET",
        "path": "/api/v1/shift/handovers/{handover_id}",
        "summary": "Fetch one shift handover and its closure accounting",
    },
    {
        "method": "POST",
        "path": "/api/v1/shift/handovers/{handover_id}/finalize",
        "summary": "Re-evaluate coverage/process routing and settle a handover",
    },
    {
        "method": "POST",
        "path": "/api/v1/shift/returns",
        "summary": "Submit an idempotent staged rectification return (分批回传)",
    },
    {
        "method": "GET",
        "path": "/api/v1/shift/alarms",
        "summary": "Keyset-paginated per-tray alarm cases (memory-bounded)",
    },
    {
        "method": "GET",
        "path": "/api/v1/shift/closures",
        "summary": "Keyset-paginated traceable closure ledger entries (销案账)",
    },
)

# Path prefixes accepted for the shift closure API.  The canonical namespace is
# /api/v1/shift; the aliases keep shop-floor/handover integrations working.
_SHIFT_PREFIXES: tuple[str, ...] = (
    "/api/v1/shift",
    "/api/v1/handover",
    "/api/v1/shift-handover",
    "/api/v1/dryer/shift",
    "/api/v1/dryer/handover",
    "/api/v1/closure",
)


def _parse_int_query(query: dict[str, list[str]], key: str, default: int) -> int:
    raw = query.get(key, [None])[0]
    if raw is None or raw == "":
        return default
    return int(raw)


def _parse_optional_int_query(query: dict[str, list[str]], key: str) -> int | None:
    raw = query.get(key, [None])[0]
    if raw is None or raw == "":
        return None
    return int(raw)


# Exact resource aliases kept outside the namespace-prefix matcher so they can
# coexist with the legacy /api/v1/dryer/commit|revisions|rollback|retract routes.
_SHIFT_EXACT_ALIASES: dict[tuple[str, str], tuple[str, str, str]] = {
    ("POST", "/api/v1/dryer/handovers"): ("create_handover", "handovers", ""),
    ("GET", "/api/v1/dryer/handovers"): ("list_handovers", "handovers", ""),
    ("POST", "/api/v1/dryer/returns"): ("submit_return", "returns", ""),
    ("GET", "/api/v1/dryer/returns"): ("list_closures", "returns", ""),
    ("GET", "/api/v1/dryer/alarms"): ("list_alarms", "alarms", ""),
    ("GET", "/api/v1/dryer/alarm-cases"): ("list_alarms", "alarms", ""),
    ("GET", "/api/v1/dryer/closures"): ("list_closures", "closures", ""),
    ("GET", "/api/v1/dryer/closure-ledger"): ("list_closures", "closures", ""),
}

_SHIFT_RETURN_TOKENS = ("returns", "return", "callbacks", "callback",
                        "rectification-returns", "rectify", "rectification")
_SHIFT_CLOSURE_TOKENS = ("closures", "closure", "ledger", "closure-ledger",
                         "entries", "closure-account", "closure_ledger")
_SHIFT_ALARM_TOKENS = ("alarms", "alarm", "alarm-cases", "cases")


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
        parsed = urlparse(raw_path)
        path = parsed.path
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

        shift_match = self._match_shift_route(verb, path)
        if shift_match is not None:
            return self._dispatch_shift(shift_match, parsed.query, body_bytes)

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
                operator=(str(payload["operator"]) if payload.get("operator") is not None else None),
                shift_key=(str(payload["shift_key"]) if payload.get("shift_key") is not None else None),
                handover_id=(str(payload["handover_id"]) if payload.get("handover_id") is not None else None),
            )
        except ShiftHandoverConflict as exc:
            return 409, {"error": "conflict", "status": "conflict",
                          "batch_key": batch_key, "detail": str(exc)}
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

    # ------------------------------------------------------------------
    # Shift handover / traceable closure ledger
    # ------------------------------------------------------------------

    @staticmethod
    def _match_shift_route(verb: str, path: str) -> tuple[str, str, str] | None:
        """Match a shift-ledger path against accepted prefixes/aliases.

        Returns ``(action, resource, ref)`` where action is one of
        ``create_handover``/``list_handovers``/``get_handover``/
        ``finalize_handover``/``submit_return``/``list_alarms``/
        ``list_closures``.
        """
        verb = verb.upper()
        exact = _SHIFT_EXACT_ALIASES.get((verb, path))
        if exact is not None:
            return exact
        # Parameterised dryer-namespaced handover aliases.
        dryer_ho_prefix = "/api/v1/dryer/handovers/"
        if path.startswith(dryer_ho_prefix):
            tail = [unquote(p) for p in path[len(dryer_ho_prefix):].split("/") if p]
            if verb == "GET" and len(tail) == 1:
                return "get_handover", "handovers", tail[0]
            if verb == "POST" and len(tail) == 2 and tail[1] == "finalize":
                return "finalize_handover", "handovers", tail[0]

        for prefix in _SHIFT_PREFIXES:
            if path != prefix and not path.startswith(prefix + "/"):
                continue
            suffix = path[len(prefix):].strip("/")
            parts = [unquote(part) for part in suffix.split("/") if part]
            if verb == "POST" and not parts:
                return None
            if verb == "POST" and parts in (["handovers"], ["handover"]):
                return "create_handover", "handovers", ""
            if verb == "GET" and parts in (["handovers"], ["handover"]):
                return "list_handovers", "handovers", ""
            if verb == "GET" and len(parts) == 1:
                if parts[0] in _SHIFT_ALARM_TOKENS:
                    return "list_alarms", "alarms", ""
                if parts[0] in _SHIFT_CLOSURE_TOKENS:
                    return "list_closures", "closures", ""
                if parts[0] in _SHIFT_RETURN_TOKENS:
                    return "list_closures", "returns", ""
                return "get_handover", "handovers", parts[0]
            if verb == "POST" and len(parts) == 1 and parts[0] in _SHIFT_RETURN_TOKENS:
                return "submit_return", "returns", ""
            if verb == "GET" and len(parts) == 2 and parts[0] in ("handovers", "handover"):
                return "get_handover", "handovers", parts[1]
            if verb == "POST" and len(parts) == 3 and parts[0] in ("handovers", "handover") and parts[2] == "finalize":
                return "finalize_handover", "handovers", parts[1]
        return None

    def _dispatch_shift(
        self, match: tuple[str, str, str], query: str, body_bytes: bytes,
    ) -> tuple[int, dict[str, Any]]:
        action, _resource, ref = match
        params = parse_qs(query, keep_blank_values=True)
        try:
            if action == "list_alarms":
                return self._shift_list_alarms(params)
            if action == "list_closures":
                return self._shift_list_closures(params)
            if action == "list_handovers":
                return self._shift_list_handovers(params)
            if action == "get_handover":
                return self._shift_get_handover(ref)
            if action == "finalize_handover":
                return self._shift_finalize(ref, body_bytes)
            if action in ("create_handover", "submit_return"):
                payload, error = self._parse_json_body(body_bytes)
                if error is not None:
                    return 400, error
                if action == "create_handover":
                    return self._shift_create_handover(payload)
                return self._shift_submit_return(payload)
        except ShiftHandoverConflict as exc:
            return 409, {"error": "shift_handover_conflict", "detail": str(exc)}
        except (ShiftHandoverError, KeyError, TypeError, ValueError) as exc:
            return 400, {"error": "invalid_shift_request", "detail": str(exc)}
        return 404, {"error": "not_found", "action": action}

    @staticmethod
    def _parse_json_body(body_bytes: bytes) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        try:
            payload = json.loads(body_bytes.decode("utf-8") or "{}")
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, {"error": "invalid_json", "detail": str(exc)}
        if not isinstance(payload, dict):
            return None, {"error": "payload_must_be_object"}
        return payload, None

    def _shift_create_handover(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        result = self.pipeline.open_shift_handover(payload)
        return 200, result

    def _shift_submit_return(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        receipt = self.pipeline.submit_shift_return(payload)
        status = receipt.get("status")
        if status == "conflict":
            return 409, receipt
        if status == "handover_not_found":
            return 404, receipt
        return 200, receipt

    def _shift_get_handover(self, ref: str) -> tuple[int, dict[str, Any]]:
        record = self.pipeline.get_shift_handover(ref)
        if record is None:
            return 404, {"error": "handover_not_found", "handover_id": ref}
        return 200, record

    def _shift_finalize(self, ref: str, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
        _payload, error = self._parse_json_body(body_bytes)
        if error is not None and body_bytes:
            return 400, error
        result = self.pipeline.finalize_shift_handover(ref)
        if result.get("status") == "handover_not_found":
            return 404, result
        if result.get("status") == "conflict_revision":
            return 409, result
        return 200, result

    def _shift_list_handovers(self, params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        try:
            status = params.get("status", [None])[0]
            limit = _parse_int_query(params, "limit", 100)
            offset = _parse_int_query(params, "offset", 0)
        except ValueError as exc:
            return 400, {"error": "invalid_pagination", "detail": str(exc)}
        return 200, self.pipeline.list_shift_handovers(status=status, limit=limit, offset=offset)

    def _shift_list_alarms(self, params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        try:
            page = self.pipeline.query_shift_alarms(
                handover_id=params.get("handover_id", [None])[0],
                status=params.get("status", [None])[0],
                lot_id=params.get("lot_id", [None])[0],
                tier_id=_parse_optional_int_query(params, "tier_id"),
                tray_index=_parse_optional_int_query(params, "tray_index"),
                cursor=_parse_int_query(params, "cursor", 0),
                limit=_parse_int_query(params, "limit", 100),
            )
        except ValueError as exc:
            return 400, {"error": "invalid_alarm_query", "detail": str(exc)}
        page["summary"] = self.pipeline.shift_alarm_summary(
            params.get("handover_id", [None])[0]
        )
        return 200, page

    def _shift_list_closures(self, params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        try:
            page = self.pipeline.query_shift_closures(
                handover_id=params.get("handover_id", [None])[0],
                return_id=params.get("return_id", [None])[0],
                cursor=_parse_int_query(params, "cursor", 0),
                limit=_parse_int_query(params, "limit", 100),
            )
        except ValueError as exc:
            return 400, {"error": "invalid_closure_query", "detail": str(exc)}
        return 200, page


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
