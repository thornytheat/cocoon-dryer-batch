"""Unit tests for HTTP API router, ephemeral-port smoke test, and CLI subcommands."""

from __future__ import annotations

import io
import json
import threading
import unittest
import urllib.request
from contextlib import redirect_stdout

from cocoon_dryer_batch.cli import main as cli_main
from cocoon_dryer_batch.http_api import DryerApiRouter, create_http_server
from cocoon_dryer_batch.pipeline import CocoonDryerPipeline


def _sample_commit_body(batch_key: str = "api-lot-1", expected_rev: int = 0) -> bytes:
    payload = {
        "batch_key": batch_key,
        "cutoff_ts": 3600,
        "expected_revision": expected_rev,
        "micro_batch_size": 2,
        "samples": [
            {
                "lot_id": "API-1",
                "tier_id": 1,
                "tray_index": 1,
                "stage_ts": 1200,
                "wet_bulb_c": 61.5,
                "mass_loss_g": 17.8,
                "airflow_mps": 1.81,
                "weight_kg": 4.2,
            },
            {
                "lot_id": "API-2",
                "tier_id": 2,
                "tray_index": 1,
                "stage_ts": 1800,
                "wet_bulb_c": 62.7,
                "mass_loss_g": 18.6,
                "airflow_mps": 1.76,
                "weight_kg": 4.5,
            },
        ],
    }
    return json.dumps(payload).encode("utf-8")


class TestApiAndCli(unittest.TestCase):
    """Verify direct HTTP router endpoints, live localhost smoke test, and CLI modes."""

    def test_router_healthz_routes_and_full_commit_retract_rollback_flow(self) -> None:
        pipeline = CocoonDryerPipeline(db_path=":memory:")
        router = DryerApiRouter(pipeline)
        try:
            code, health = router.dispatch("GET", "/healthz")
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code, routes = router.dispatch("GET", "/routes")
            self.assertEqual(code, 200)
            paths = {r["path"] for r in routes["routes"]}
            self.assertIn("/api/v1/dryer/commit", paths)
            self.assertIn("/api/v1/dryer/revisions", paths)
            self.assertIn("/api/v1/dryer/rollback", paths)
            self.assertIn("/api/v1/dryer/retract", paths)

            c_code, c_body = router.dispatch(
                "POST", "/api/v1/dryer/commit", _sample_commit_body("api-1", 0)
            )
            self.assertEqual(c_code, 200)
            self.assertEqual(c_body["status"], "committed")
            self.assertEqual(c_body["revision"], 1)

            # Optimistic lock conflict on stale expected_revision=0 with new batch key.
            cf_code, cf_body = router.dispatch(
                "POST", "/api/v1/dryer/commit", _sample_commit_body("api-2", 0)
            )
            self.assertEqual(cf_code, 409)
            self.assertEqual(cf_body["status"], "conflict")

            # Retract committed lot.
            ret_code, ret_body = router.dispatch(
                "POST",
                "/api/v1/dryer/retract",
                json.dumps({"batch_key": "api-1"}).encode("utf-8"),
            )
            self.assertEqual(ret_code, 200)
            self.assertEqual(ret_body["status"], "retracted")

            # Roll back to revision 0.
            rb_code, rb_body = router.dispatch(
                "POST",
                "/api/v1/dryer/rollback",
                json.dumps({"target_revision": 0}).encode("utf-8"),
            )
            self.assertEqual(rb_code, 200)
            self.assertTrue(rb_body["ok"])
            self.assertFalse(rb_body["has_pending_accum"])

            rev_code, rev_body = router.dispatch("GET", "/api/v1/dryer/revisions")
            self.assertEqual(rev_code, 200)
            self.assertEqual(rev_body["head_revision"], 0)
        finally:
            pipeline.close()

    def test_router_error_handling_bad_json_and_404(self) -> None:
        pipeline = CocoonDryerPipeline(db_path=":memory:")
        router = DryerApiRouter(pipeline)
        try:
            code, _ = router.dispatch("POST", "/api/v1/dryer/commit", b"{bad json")
            self.assertEqual(code, 400)
            code404, _ = router.dispatch("GET", "/unknown")
            self.assertEqual(code404, 404)
            code_nf, _ = router.dispatch(
                "POST",
                "/api/v1/dryer/retract",
                json.dumps({"batch_key": "does-not-exist"}).encode("utf-8"),
            )
            self.assertEqual(code_nf, 404)
        finally:
            pipeline.close()

    def test_ephemeral_port_http_smoke(self) -> None:
        pipeline = CocoonDryerPipeline(db_path=":memory:")
        server = create_http_server(host="127.0.0.1", port=0, pipeline=pipeline)
        port = server.server_address[1]
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)
            pipeline.close()

    def test_cli_demo_outputs_valid_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["command"], "demo")
        self.assertEqual(parsed["idempotent_replay_a"], "idempotent_replay")

    def test_cli_bench_outputs_throughput_and_memory(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "60", "--batches", "3"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["command"], "bench")
        self.assertGreater(parsed["items_per_sec"], 0.0)
        self.assertGreater(parsed["peak_memory_kb"], 0.0)

    def test_cli_fault_replay_passes_all_checks(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["fault-replay"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["command"], "fault-replay")
        self.assertTrue(parsed["parity"]["all_passed"])
        self.assertTrue(parsed["stale_revision_rejected"])
        self.assertTrue(parsed["late_retraction_exact"])
        self.assertTrue(parsed["rollback_cleared_stale_accum"])


if __name__ == "__main__":
    unittest.main()
