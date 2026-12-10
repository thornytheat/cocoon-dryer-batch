"""Unit and flow tests for the shift handover traceable alarm-closure ledger.

Covers the acceptance story:
* whole-batch scorch rejection persists every per-tray alarm (no evidence loss);
* the shift entry forms an append-only, traceable 销案账;
* staged returns keep unreviewed and old-process trays effective/open;
* full valid coverage admits qualified trays to the master ledger and clears
  all open alarms;
* retrying the same return never duplicates closures;
* alarm queries are keyset-paged/streamed with peak memory independent of
  historical alarm volume;
* the system routes settlement to the original handover or a linked re-bake
  record according to coverage and process validity;
* HTTP routes, CLI probes, and SQLite durability behave.
"""

from __future__ import annotations

import json
import os
import tempfile
import tracemalloc
import unittest

from cocoon_dryer_batch.cli import main as cli_main
from cocoon_dryer_batch.http_api import DryerApiRouter
from cocoon_dryer_batch.pipeline import CocoonDryerPipeline
from cocoon_dryer_batch.scorch_drift_guard.contracts import ScorchGuardPolicy
from cocoon_dryer_batch.shift_handover import (
    ROUTING_CREATE_REBAKE,
    ROUTING_PENDING,
    ROUTING_REUSE_ORIGINAL,
    ShiftHandoverService,
    decide_routing,
    normalize_verdict,
)
from cocoon_dryer_batch.silk_ckpt_store import SilkCkptStore
from cocoon_dryer_batch.tray_lot_ingest import TraySample


CURRENT_PROFILE = 2


def scorch_samples() -> list[TraySample]:
    """8 trays: 4 scorch at current profile, 2 stale-profile, 2 nominal."""
    def tray(lot: str, tier: int, index: int, wb: float, prof: int = CURRENT_PROFILE) -> TraySample:
        return TraySample(
            lot_id=lot, tier_id=tier, tray_index=index, stage_ts=1200,
            wet_bulb_c=wb, mass_loss_g=round(18.0 + tier * 0.5, 3),
            airflow_mps=round(1.85 - tier * 0.04, 3), weight_kg=4.0, profile_rev=prof,
        )

    return [
        tray("LOT-A", 1, 1, 99.0), tray("LOT-A", 1, 2, 101.0),
        tray("LOT-A", 2, 1, 103.0), tray("LOT-A", 2, 2, 105.0),
        tray("LOT-A", 3, 1, 70.0, prof=1), tray("LOT-A", 3, 2, 71.0, prof=1),
        tray("LOT-A", 1, 9, 62.0), tray("LOT-A", 2, 9, 63.0),
    ]


def make_pipeline(db_path: str = ":memory:") -> CocoonDryerPipeline:
    return CocoonDryerPipeline(
        db_path=db_path, guard_policy=ScorchGuardPolicy(expected_profile_rev=CURRENT_PROFILE),
    )


def verdict_item(tier: int, index: int, verdict: str = "qualified", profile_rev: int | None = None,
                 lot: str = "LOT-A") -> dict:
    item = {"lot_id": lot, "tier_id": tier, "tray_index": index, "verdict": verdict}
    if profile_rev is not None:
        item["profile_rev"] = profile_rev
    return item


class TestEvidencePreservation(unittest.TestCase):
    """A whole-batch rejection must retain the shift failure AND every tray alarm."""

    def test_halt_persists_handover_and_every_per_tray_alarm(self) -> None:
        pipeline = make_pipeline()
        try:
            result = pipeline.commit_tray_lot(
                "batch-reject-1", scorch_samples(), 3600, expected_revision=0,
                operator="甲", shift_key="SHIFT-1",
            )
            self.assertEqual(result["status"], "halted_scorch_guard")
            self.assertEqual(result["quarantined_count"], 6)
            self.assertTrue(result["evidence_persisted"])
            hid = result["handover_id"]
            self.assertEqual(hid, "HO-batch-reject-1")
            self.assertEqual(result["alarm_case_count"], 6)

            summary = pipeline.shift_alarm_summary(hid)
            self.assertEqual(summary["total_alarms"], 6)
            self.assertEqual(summary["open_alarms"], 6)
            self.assertFalse(summary["alarm_cleared"])

            page = pipeline.query_shift_alarms(handover_id=hid, limit=50)
            self.assertEqual(page["total"], 6)
            keys = {(a["lot_id"], a["tier_id"], a["tray_index"]) for a in page["items"]}
            self.assertIn(("LOT-A", 3, 1), keys)  # stale-profile alarm preserved
            self.assertIn(("LOT-A", 2, 2), keys)  # scorch alarm preserved
            kinds = {a["alarm_kind"] for a in page["items"]}
            self.assertEqual(kinds, {"scorch", "stale_profile"})

            # Legacy audit table and the revisions snapshot both expose the evidence.
            holds = pipeline.store.list_scorch_holds()
            self.assertEqual(len(holds), 6)
            self.assertTrue(all(h.status == "open" and h.handover_id == hid for h in holds))
            snapshot = pipeline.get_revisions_snapshot()
            self.assertEqual(snapshot["shift_alarm_summary"]["open_alarms"], 6)
            # The rejected lot never entered the master revision ledger.
            self.assertEqual(snapshot["head_revision"], 0)
            self.assertEqual(pipeline.store.get_batch("batch-reject-1"), None)
        finally:
            pipeline.close()

    def test_repeated_halt_commit_is_idempotent_and_keeps_single_evidence_set(self) -> None:
        pipeline = make_pipeline()
        try:
            first = pipeline.commit_tray_lot("batch-reject-2", scorch_samples(), 3600)
            second = pipeline.commit_tray_lot("batch-reject-2", scorch_samples(), 3600)
            self.assertEqual(first["handover_id"], second["handover_id"])
            self.assertTrue(second["handover_replayed"])
            page = pipeline.query_shift_alarms(handover_id=second["handover_id"], limit=100)
            self.assertEqual(page["total"], 6)
            self.assertEqual(pipeline.store.count_shift_handovers(), 1)
        finally:
            pipeline.close()

    def test_evidence_survives_reopen_from_file_sqlite(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "shift.db")
            pipeline = make_pipeline(db_path)
            result = pipeline.commit_tray_lot("batch-durable", scorch_samples(), 3600)
            hid = result["handover_id"]
            pipeline.close()

            reopened = CocoonDryerPipeline(
                db_path=db_path, guard_policy=ScorchGuardPolicy(expected_profile_rev=CURRENT_PROFILE),
            )
            try:
                self.assertEqual(reopened.shift_alarm_summary(hid)["total_alarms"], 6)
                handover = reopened.get_shift_handover(hid)
                self.assertEqual(handover["status"], "rejected")
                self.assertEqual(handover["operator"], "")  # not supplied above
            finally:
                reopened.close()


class TestStagedReturnsAndClosureAccount(unittest.TestCase):
    """Batchwise returns progress the closure account without premature clearing."""

    def setUp(self) -> None:
        self.pipeline = make_pipeline()
        self.halt = self.pipeline.commit_tray_lot("batch-flow", scorch_samples(), 3600, operator="甲")
        self.hid = self.halt["handover_id"]

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_partial_return_closes_only_reviewed_valid_trays(self) -> None:
        receipt = self.pipeline.submit_shift_return({
            "return_id": "RET-1", "handover_id": self.hid, "reviewer": "乙",
            "profile_rev": CURRENT_PROFILE,
            "items": [
                verdict_item(1, 1), verdict_item(1, 2, verdict="合格"),
                # Old-process tray returned under profile_rev=1 stays effective/open.
                verdict_item(3, 1, profile_rev=1),
            ],
        })
        self.assertEqual(receipt["status"], "applied")
        self.assertEqual(receipt["qualified_count"], 2)
        self.assertEqual(receipt["invalid_count"], 1)
        self.assertEqual(receipt["open_alarm_count"], 4)
        self.assertFalse(receipt["coverage_complete"])
        self.assertEqual(receipt["routing_decision"], ROUTING_PENDING)
        self.assertEqual(receipt["handover_status"], "rectifying")

        summary = self.pipeline.shift_alarm_summary(self.hid)
        self.assertEqual(summary["open_alarms"], 4)
        self.assertEqual(summary["closed_qualified"], 2)

        closures = self.pipeline.query_shift_closures(handover_id=self.hid, limit=100)
        self.assertEqual(closures["total"], 3)  # 2 closures + 1 invalid-process audit event
        actions = {entry["action"]: 0 for entry in closures["items"]}
        for entry in closures["items"]:
            actions[entry["action"]] = actions.get(entry["action"], 0) + 1
        self.assertEqual(actions["close_qualified"], 2)
        self.assertEqual(actions["hold_invalid_process"], 1)

        # The old-process case is still open and carries the reason in its outcome.
        invalid_outcome = [i for i in receipt["items"] if i["action"] == "hold_invalid_process"][0]
        self.assertEqual(invalid_outcome["after_status"], "open")
        self.assertIn("profile_rev=1", invalid_outcome["note"])

    def test_same_return_retry_does_not_duplicate_closures(self) -> None:
        payload = {
            "return_id": "RET-IDEM", "handover_id": self.hid,
            "items": [verdict_item(1, 1), verdict_item(1, 2)],
        }
        first = self.pipeline.submit_shift_return(payload)
        self.assertEqual(first["status"], "applied")
        closures_before = self.pipeline.query_shift_closures(handover_id=self.hid, limit=100)["total"]
        cases_before = {a["tray_key"]: a["status"] for a in
                        self.pipeline.query_shift_alarms(handover_id=self.hid, limit=100)["items"]}

        retry = self.pipeline.submit_shift_return(dict(payload))
        self.assertEqual(retry["status"], "idempotent_replay")
        self.assertTrue(retry["replayed"])
        self.assertEqual(retry["appended_closures"], 0)
        closures_after = self.pipeline.query_shift_closures(handover_id=self.hid, limit=100)["total"]
        self.assertEqual(closures_before, closures_after)
        cases_after = {a["tray_key"]: a["status"] for a in
                       self.pipeline.query_shift_alarms(handover_id=self.hid, limit=100)["items"]}
        self.assertEqual(cases_before, cases_after)
        self.assertEqual(self.pipeline.store.get_rectification_return("RET-IDEM").status, "applied")

        # Same return id with a different payload is a conflict, not a second application.
        conflicting = self.pipeline.submit_shift_return({
            **payload, "items": [verdict_item(2, 1)],
        })
        self.assertEqual(conflicting["status"], "conflict")
        self.assertEqual(
            self.pipeline.query_shift_closures(handover_id=self.hid, limit=100)["total"],
            closures_before,
        )

    def test_unknown_tray_and_unknown_handover_are_handled(self) -> None:
        receipt = self.pipeline.submit_shift_return({
            "return_id": "RET-UNKNOWN-TRAY", "handover_id": self.hid,
            "items": [verdict_item(9, 99)],
        })
        self.assertEqual(receipt["status"], "applied")
        self.assertEqual(receipt["unknown_count"], 1)
        self.assertEqual(receipt["appended_closures"], 0)

        missing = self.pipeline.submit_shift_return({
            "return_id": "RET-MISSING-HO", "handover_id": "HO-DOES-NOT-EXIST", "items": [],
        })
        self.assertEqual(missing["status"], "handover_not_found")

    def test_unrecognized_verdict_and_missing_identity_raise(self) -> None:
        with self.assertRaises(ValueError):
            self.pipeline.submit_shift_return({
                "return_id": "RET-BAD-VERDICT", "handover_id": self.hid,
                "items": [{"lot_id": "LOT-A", "tier_id": 1, "tray_index": 1, "verdict": "maybe"}],
            })
        with self.assertRaises(ValueError):
            self.pipeline.submit_shift_return({
                "return_id": "RET-BAD-ITEM", "handover_id": self.hid,
                "items": [{"lot_id": "LOT-A", "tier_id": 1}],
            })


class TestCompletionMasterLedgerAndRouting(unittest.TestCase):
    def _complete_reuse(self, pipeline: CocoonDryerPipeline, hid: str) -> dict:
        first = pipeline.submit_shift_return({
            "return_id": "R1", "handover_id": hid,
            "items": [verdict_item(1, 1), verdict_item(1, 2), verdict_item(3, 1, profile_rev=1)],
        })
        self.assertEqual(first["open_alarm_count"], 4)
        second = pipeline.submit_shift_return({
            "return_id": "R2", "handover_id": hid,
            "items": [
                verdict_item(2, 1), verdict_item(2, 2),
                verdict_item(3, 1, profile_rev=2), verdict_item(3, 2, profile_rev=2),
            ],
        })
        self.assertEqual(second["status"], "applied")
        return second

    def test_full_valid_coverage_reuses_original_and_admits_qualified(self) -> None:
        pipeline = make_pipeline()
        try:
            halt = pipeline.commit_tray_lot("batch-reuse", scorch_samples(), 3600)
            hid = halt["handover_id"]
            receipt = self._complete_reuse(pipeline, hid)

            self.assertEqual(receipt["open_alarm_count"], 0)
            self.assertTrue(receipt["coverage_complete"])
            self.assertEqual(receipt["routing_decision"], ROUTING_REUSE_ORIGINAL)
            self.assertEqual(receipt["handover_status"], "completed_reuse")
            master = receipt["master_ledger"]
            self.assertIsNotNone(master)
            self.assertEqual(master["batch_key"], "batch-reuse__rectify")
            self.assertEqual(master["active_count"], 6)
            self.assertGreaterEqual(master["revision"], 1)

            summary = pipeline.shift_alarm_summary(hid)
            self.assertTrue(summary["alarm_cleared"])
            self.assertEqual(summary["closed_qualified"], 6)

            # Qualified trays are now in the master ledger (revision + tray batch).
            active_batches = pipeline.store.list_active_batches()
            keys = {b.batch_key for b in active_batches}
            self.assertIn("batch-reuse__rectify", keys)
            head = pipeline.store.get_head_record()
            self.assertEqual(head.revision, master["revision"])
            self.assertEqual(head.total_active_trays, 6)

            # All legacy holds are closed too (unified 告警清零 view).
            self.assertEqual(pipeline.store.count_open_scorch_holds(), 0)
            holds = pipeline.store.list_scorch_holds()
            self.assertTrue(all(h.status == "closed" and h.closed_at is not None for h in holds))

            # The settled handover is idempotent on a later identical return chain replay.
            replay = pipeline.submit_shift_return({
                "return_id": "R2", "handover_id": hid,
                "items": [
                    verdict_item(2, 1), verdict_item(2, 2),
                    verdict_item(3, 1, profile_rev=2), verdict_item(3, 2, profile_rev=2),
                ],
            })
            self.assertEqual(replay["status"], "idempotent_replay")
            self.assertEqual(pipeline.store.get_head_record().revision, master["revision"])
        finally:
            pipeline.close()

    def test_confirmed_rejected_trays_do_not_enter_master_ledger(self) -> None:
        pipeline = make_pipeline()
        try:
            halt = pipeline.commit_tray_lot("batch-mixed", scorch_samples(), 3600)
            hid = halt["handover_id"]
            # Close five as qualified; one scorch tray is re-confirmed rejected.
            items = [
                verdict_item(1, 1), verdict_item(1, 2), verdict_item(2, 1),
                verdict_item(3, 1, profile_rev=2), verdict_item(3, 2, profile_rev=2),
                verdict_item(2, 2, verdict="still_scorched"),
            ]
            receipt = pipeline.submit_shift_return({"return_id": "MIX-1", "handover_id": hid, "items": items})
            self.assertEqual(receipt["open_alarm_count"], 0)
            self.assertEqual(receipt["routing_decision"], ROUTING_REUSE_ORIGINAL)
            self.assertEqual(receipt["qualified_count"], 5)
            self.assertEqual(receipt["rejected_count"], 1)
            self.assertEqual(receipt["master_ledger"]["active_count"], 5)
            summary = pipeline.shift_alarm_summary(hid)
            self.assertEqual(summary["closed_qualified"], 5)
            self.assertEqual(summary["closed_rejected"], 1)
            self.assertTrue(summary["alarm_cleared"])
        finally:
            pipeline.close()

    def test_explicit_rebake_marker_creates_linked_separate_record(self) -> None:
        pipeline = make_pipeline()
        try:
            samples = [
                TraySample("LOT-A", 1, 1, 1200, 99.5, 18.5, 1.2, 4.0, profile_rev=2),
                TraySample("LOT-A", 1, 2, 1200, 100.2, 18.6, 1.1, 4.1, profile_rev=2),
                TraySample("LOT-A", 2, 1, 1200, 101.0, 19.0, 1.0, 4.2, profile_rev=2),
                TraySample("LOT-A", 2, 2, 1200, 62.0, 18.0, 1.8, 4.0, profile_rev=2),
            ]  # 3 scorch alarms + 1 nominal; quarantine ratio 0.75 -> halt
            halt = pipeline.commit_tray_lot("batch-rebake", samples, 3600)
            hid = halt["handover_id"]
            self.assertEqual(halt["alarm_case_count"], 3)
            receipt = pipeline.submit_shift_return({
                "return_id": "RB-1", "handover_id": hid, "reviewer": "复烘班长",
                "rebake_batch_key": "batch-rebake-rebake-run",
                "rebake_handover_id": "HO-REBAKE-MANUAL",
                "items": [verdict_item(1, 1, lot="LOT-A"), verdict_item(1, 2, lot="LOT-A"),
                          verdict_item(2, 1, lot="LOT-A")],
            })
            self.assertEqual(receipt["routing_decision"], ROUTING_CREATE_REBAKE)
            self.assertEqual(receipt["handover_status"], "completed_rebake")
            self.assertEqual(receipt["rebake_handover_id"], "HO-REBAKE-MANUAL")
            self.assertEqual(receipt["master_ledger"]["batch_key"], "batch-rebake-rebake-run")

            child = pipeline.get_shift_handover("HO-REBAKE-MANUAL")
            self.assertIsNotNone(child)
            self.assertEqual(child["record_kind"], "rebake")
            self.assertEqual(child["parent_handover_id"], hid)
            self.assertEqual(child["status"], "completed_rebake")
            self.assertEqual(child["master_revision"], receipt["master_ledger"]["revision"])

            closures = pipeline.query_shift_closures(handover_id=hid, limit=100)
            transfer = [e for e in closures["items"] if e["action"] == "transfer_to_rebake"]
            self.assertEqual(len(transfer), 3)
            self.assertTrue(all(e["closure_kind"] == "transfer_rebake" for e in transfer))
            self.assertEqual(pipeline.store.count_open_scorch_holds(), 0)

            # Master ledger carries the re-bake batch, not the original rejected key.
            batch_row = pipeline.store.get_batch("batch-rebake-rebake-run")
            self.assertIsNotNone(batch_row)
            self.assertEqual(batch_row.status, "committed")
            self.assertIsNone(pipeline.store.get_batch("batch-rebake"))
        finally:
            pipeline.close()

    def test_process_change_to_valid_new_profile_routes_to_rebake(self) -> None:
        # Handover opened under governing profile 1; service now enforces profile 2.
        store = SilkCkptStore(":memory:")
        try:
            svc = ShiftHandoverService(store, policy=ScorchGuardPolicy(expected_profile_rev=2))
            opened = svc.open_handover({
                "handover_id": "HO-PROC-CHANGE", "source_batch_key": "batch-old-process",
                "governing_profile_rev": 1, "expected_profile_rev": 2,
                "alarms": [
                    {"lot_id": "P", "tier_id": 1, "tray_index": 1, "reason": "wet_bulb_scorch_limit",
                     "risk_score": 30.0, "profile_rev": 1},
                    {"lot_id": "P", "tier_id": 1, "tray_index": 2, "reason": "wet_bulb_scorch_limit",
                     "risk_score": 31.0, "profile_rev": 1},
                ],
            })
            self.assertEqual(opened["status"], "opened")
            receipt = svc.submit_return({
                "return_id": "PC-1", "handover_id": "HO-PROC-CHANGE",
                "items": [
                    {"lot_id": "P", "tier_id": 1, "tray_index": 1, "verdict": "qualified", "profile_rev": 2},
                    {"lot_id": "P", "tier_id": 1, "tray_index": 2, "verdict": "qualified", "profile_rev": 2},
                ],
            }).to_dict()
            self.assertEqual(receipt["routing_decision"], ROUTING_CREATE_REBAKE)
            self.assertTrue(receipt["handover"]["routed_handover_id"].endswith("#REBAKE"))
            child = svc.get_handover(receipt["rebake_handover_id"])
            self.assertEqual(child.record_kind, "rebake")
        finally:
            store.close()

    def test_routing_policy_truth_table(self) -> None:
        pending = decide_routing(coverage_complete=False, process_valid=True, same_process=True,
                                 rebake_requested=False, open_count=3, alarm_total=6)
        self.assertEqual(pending.mode, ROUTING_PENDING)
        stale = decide_routing(coverage_complete=True, process_valid=False, same_process=True,
                               rebake_requested=False, open_count=1, alarm_total=6)
        self.assertEqual(stale.mode, ROUTING_PENDING)
        reuse = decide_routing(coverage_complete=True, process_valid=True, same_process=True,
                               rebake_requested=False, alarm_total=6)
        self.assertEqual(reuse.mode, ROUTING_REUSE_ORIGINAL)
        rebake_hint = decide_routing(coverage_complete=True, process_valid=True, same_process=True,
                                     rebake_requested=True, alarm_total=6)
        self.assertEqual(rebake_hint.mode, ROUTING_CREATE_REBAKE)
        process_change = decide_routing(coverage_complete=True, process_valid=True, same_process=False,
                                        rebake_requested=False, alarm_total=6)
        self.assertEqual(process_change.mode, ROUTING_CREATE_REBAKE)

    def test_verdict_normalization_accepts_shop_floor_tokens(self) -> None:
        self.assertEqual(normalize_verdict("合格"), "qualified")
        self.assertEqual(normalize_verdict("PASS"), "qualified")
        self.assertEqual(normalize_verdict("still_scorched"), "rejected")
        self.assertEqual(normalize_verdict("不合格"), "rejected")
        with self.assertRaises(ValueError):
            normalize_verdict("unknown")


class TestPagedMemoryBoundedQueries(unittest.TestCase):
    def test_keyset_pages_cover_history_without_overlap(self) -> None:
        store = SilkCkptStore(":memory:")
        try:
            svc = ShiftHandoverService(store)
            store.bulk_seed_alarm_cases(total=250, handover_count=5)
            page1 = svc.query_alarms(limit=50)
            self.assertEqual(len(page1.items), 50)
            self.assertTrue(page1.has_more)
            cursor = page1.next_cursor
            seen_ids = {a.case_id for a in page1.items}
            total_seen = len(page1.items)
            while True:
                page = svc.query_alarms(cursor=cursor, limit=50)
                self.assertTrue(seen_ids.isdisjoint({a.case_id for a in page.items}))
                seen_ids.update(a.case_id for a in page.items)
                total_seen += len(page.items)
                if page.next_cursor is None:
                    break
                cursor = page.next_cursor
            self.assertEqual(total_seen, 250)
            self.assertEqual(page1.total, 250)
            streamed = list(svc.stream_alarm_cases(batch_size=37))
            self.assertEqual(len(streamed), 250)
            self.assertEqual(len({a.case_id for a in streamed}), 250)
        finally:
            store.close()

    def test_streaming_query_peak_memory_is_history_independent(self) -> None:
        outer_store = SilkCkptStore(":memory:")
        try:
            report = ShiftHandoverService(outer_store).run_alarm_memory_probe(
                sizes=(500, 5_000), page_size=100,
            )
        finally:
            outer_store.close()
        self.assertTrue(report.bounded_ok, report.to_dict())
        self.assertEqual(report.scanned_by_size[500], 500)
        self.assertEqual(report.scanned_by_size[5_000], 5_000)
        # Peak at 10x history must stay within a generous bounded factor.
        self.assertLess(report.growth_ratio, 2.5)

    def test_large_history_stream_keeps_tracemalloc_peak_bounded(self) -> None:
        store = SilkCkptStore(":memory:")
        try:
            svc = ShiftHandoverService(store)
            total = 20_000
            store.bulk_seed_alarm_cases(total=total, handover_count=20)
            was_tracing = tracemalloc.is_tracing()
            if not was_tracing:
                tracemalloc.start()
            tracemalloc.reset_peak()
            count = 0
            for _case in svc.stream_alarm_cases(batch_size=256):
                count += 1
            _current, peak_bytes = tracemalloc.get_traced_memory()
            if not was_tracing:
                tracemalloc.stop()
            self.assertEqual(count, total)
            # One page of dataclasses plus SQLite/page-cache overhead; well under 8 MiB.
            self.assertLess(peak_bytes, 8 * 1024 * 1024, f"peak={peak_bytes}")
        finally:
            store.close()


class TestShiftHttpAndCli(unittest.TestCase):
    def test_http_commit_halt_then_return_flow_and_queries(self) -> None:
        pipeline = make_pipeline()
        router = DryerApiRouter(pipeline)
        try:
            body = json.dumps({
                "batch_key": "http-shift-1", "cutoff_ts": 3600, "expected_revision": 0,
                "operator": "http-op", "samples": [s.to_dict() for s in scorch_samples()],
            }).encode()
            code, halt = router.dispatch("POST", "/api/v1/dryer/commit", body)
            self.assertEqual(code, 422)
            self.assertEqual(halt["status"], "halted_scorch_guard")
            hid = halt["handover_id"]
            self.assertEqual(halt["alarm_case_count"], 6)

            code, routes = router.dispatch("GET", "/routes")
            self.assertEqual(code, 200)
            paths = {r["path"] for r in routes["routes"]}
            for expected in ("/api/v1/shift/handovers", "/api/v1/shift/returns",
                             "/api/v1/shift/alarms", "/api/v1/shift/closures"):
                self.assertIn(expected, paths)

            ret = {
                "return_id": "HTTP-RET-1", "handover_id": hid,
                "items": [verdict_item(1, 1), verdict_item(1, 2), verdict_item(2, 1),
                          verdict_item(2, 2), verdict_item(3, 1, profile_rev=2),
                          verdict_item(3, 2, profile_rev=2)],
            }
            code, receipt = router.dispatch("POST", "/api/v1/shift/returns",
                                            json.dumps(ret).encode())
            self.assertEqual(code, 200, receipt)
            self.assertEqual(receipt["open_alarm_count"], 0)
            self.assertEqual(receipt["routing_decision"], ROUTING_REUSE_ORIGINAL)
            self.assertTrue(receipt["master_ledger"])

            # Retry over HTTP.
            code, replay = router.dispatch("POST", "/api/v1/shift/returns",
                                           json.dumps(ret).encode())
            self.assertEqual(code, 200)
            self.assertEqual(replay["status"], "idempotent_replay")

            code, page = router.dispatch("GET", f"/api/v1/shift/alarms?handover_id={hid}&limit=2")
            self.assertEqual(code, 200)
            self.assertEqual(len(page["items"]), 2)
            self.assertEqual(page["total"], 6)
            self.assertEqual(page["summary"]["open_alarms"], 0)

            code, closure_page = router.dispatch("GET", f"/api/v1/shift/closures?handover_id={hid}")
            self.assertEqual(code, 200)
            self.assertEqual(closure_page["total"], 6)

            code, handover = router.dispatch("GET", f"/api/v1/shift/handovers/{hid}")
            self.assertEqual(code, 200)
            self.assertEqual(handover["status"], "completed_reuse")

            # Alias namespace works.
            code, alias_page = router.dispatch("GET", f"/api/v1/handover/alarms?handover_id={hid}")
            self.assertEqual(code, 200)
            self.assertEqual(alias_page["total"], 6)

            # Error mapping.
            code, _ = router.dispatch("POST", "/api/v1/shift/returns", b"{bad")
            self.assertEqual(code, 400)
            code, _ = router.dispatch("GET", "/api/v1/shift/handovers/missing-id")
            self.assertEqual(code, 404)
            code, conflict = router.dispatch("POST", "/api/v1/shift/returns", json.dumps({
                "return_id": "HTTP-RET-1", "handover_id": hid,
                "items": [verdict_item(1, 1)],
            }).encode())
            self.assertEqual(code, 409)
            self.assertEqual(conflict["status"], "conflict")
        finally:
            pipeline.close()

    def test_shift_route_aliases_and_legacy_routes_unaffected(self) -> None:
        matcher = DryerApiRouter._match_shift_route
        self.assertEqual(matcher("GET", "/api/v1/shift/alarms")[0], "list_alarms")
        self.assertEqual(matcher("POST", "/api/v1/shift/returns")[0], "submit_return")
        self.assertEqual(matcher("POST", "/api/v1/shift/rectify")[0], "submit_return")
        self.assertEqual(matcher("GET", "/api/v1/shift/closures")[0], "list_closures")
        self.assertEqual(matcher("GET", "/api/v1/handover/handovers/HO-1")[0], "get_handover")
        self.assertEqual(
            matcher("POST", "/api/v1/shift/handovers/HO-1/finalize")[0], "finalize_handover")
        self.assertEqual(matcher("GET", "/api/v1/dryer/alarms")[0], "list_alarms")
        self.assertEqual(matcher("GET", "/api/v1/dryer/handovers/HO-1")[0], "get_handover")
        self.assertEqual(
            matcher("POST", "/api/v1/dryer/handovers/HO-1/finalize")[0], "finalize_handover")
        # Legacy dryer routes must not be swallowed by the shift matcher.
        self.assertIsNone(matcher("GET", "/api/v1/dryer/revisions"))
        self.assertIsNone(matcher("POST", "/api/v1/dryer/commit"))
        self.assertIsNone(matcher("POST", "/api/v1/dryer/rollback"))
        self.assertIsNone(matcher("POST", "/api/v1/dryer/retract"))
        self.assertIsNone(matcher("GET", "/unknown"))

    def test_cli_shift_demo_all_checks_pass(self) -> None:
        import io
        from contextlib import redirect_stdout

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["shift-demo"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["command"], "shift-demo")
        self.assertTrue(payload["all_passed"], payload["checks"])
        self.assertTrue(payload["scenario_reuse_original"]["completing_return"]["master_ledger"])
        self.assertEqual(
            payload["scenario_separate_rebake"]["return"]["routing_decision"],
            ROUTING_CREATE_REBAKE,
        )

    def test_cli_shift_memory_probe(self) -> None:
        import io
        from contextlib import redirect_stdout

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["shift-memory-probe", "--sizes", "200,2000", "--page-size", "100"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["command"], "shift-memory-probe")
        self.assertTrue(payload["memory_bounded_ok"])


class TestExplicitHandoverAndFinalize(unittest.TestCase):
    def test_explicit_open_conflict_and_finalize_flow(self) -> None:
        pipeline = make_pipeline()
        try:
            opened = pipeline.open_shift_handover({
                "handover_id": "HO-MANUAL", "source_batch_key": "manual-batch",
                "operator": "交班员",
                "alarms": [
                    {"lot_id": "M", "tier_id": 1, "tray_index": 1, "reason": "wet_bulb_scorch_limit",
                     "risk_score": 40.0},
                    {"lot_id": "M", "tier_id": 1, "tray_index": 2, "reason": "wet_bulb_scorch_limit",
                     "risk_score": 41.0},
                ],
            })
            self.assertEqual(opened["status"], "opened")
            self.assertEqual(opened["alarm_count"], 2)
            replay = pipeline.open_shift_handover({
                "handover_id": "HO-MANUAL", "source_batch_key": "manual-batch",
                "alarms": [
                    {"lot_id": "M", "tier_id": 1, "tray_index": 1, "reason": "wet_bulb_scorch_limit",
                     "risk_score": 40.0},
                    {"lot_id": "M", "tier_id": 1, "tray_index": 2, "reason": "wet_bulb_scorch_limit",
                     "risk_score": 41.0},
                ],
            })
            self.assertEqual(replay["status"], "idempotent_replay")

            not_complete = pipeline.finalize_shift_handover("HO-MANUAL")
            self.assertEqual(not_complete["status"], "not_complete")

            pipeline.submit_shift_return({
                "return_id": "MANUAL-R1", "handover_id": "HO-MANUAL",
                "items": [
                    {"lot_id": "M", "tier_id": 1, "tray_index": 1, "verdict": "qualified"},
                    {"lot_id": "M", "tier_id": 1, "tray_index": 2, "verdict": "qualified"},
                ],
            })
            already = pipeline.finalize_shift_handover("HO-MANUAL")
            self.assertEqual(already["status"], "already_finalized")
            missing = pipeline.finalize_shift_handover("HO-NOPE")
            self.assertEqual(missing["status"], "handover_not_found")
        finally:
            pipeline.close()


if __name__ == "__main__":
    unittest.main()
