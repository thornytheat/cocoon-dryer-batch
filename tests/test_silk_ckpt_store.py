"""Unit tests for silk_ckpt_store SQLite WAL locking, rollback, and retraction."""

from __future__ import annotations

import os
import tempfile
import unittest

from cocoon_dryer_batch.airflow_step_acc import (
    AirflowStepAccService,
    StepAccConfig,
    initial_weight_state,
)
from cocoon_dryer_batch.moisture_curve_norm import MoistureCurveNormService
from cocoon_dryer_batch.oven_zone_reduce import OvenZoneReduceService
from cocoon_dryer_batch.scorch_drift_guard import TrayGuardDecision
from cocoon_dryer_batch.silk_ckpt_store import SilkCkptStore
from cocoon_dryer_batch.tray_lot_ingest import TraySample


def _sample_reduction():
    raw = [
        TraySample("S1", 1, 1, 1000, 62.5, 18.4, 1.78, 4.2),
        TraySample("S2", 2, 1, 1400, 63.1, 19.0, 1.72, 4.4),
    ]
    normed, _ = MoistureCurveNormService().normalize_batch(raw)
    red_svc = OvenZoneReduceService()
    zmap = red_svc.summarize_partition(normed)
    return red_svc.finalize(zmap), red_svc.serialize_zone_map(zmap)


class TestSilkCkptStore(unittest.TestCase):
    """Verify SQLite WAL durability, optimistic locks, idempotency, rollback, and retraction."""

    def test_wal_mode_optimistic_lock_and_idempotent_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "dryer.db")
            store = SilkCkptStore(db_path=db_path)
            try:
                self.assertEqual(store.journal_mode(), "wal")
                red, zjson = _sample_reduction()
                st1 = initial_weight_state(weights=(0.98, 0.99, 1.01), revision=1, step_count=1)

                c1 = store.commit_batch(
                    batch_key="lot-001",
                    expected_revision=0,
                    new_weight_state=st1,
                    active_count=red.total_active,
                    quarantined_count=0,
                    payload_digest="dig-001",
                    exact_digest=red.exact_digest,
                    reduction_json=zjson,
                )
                self.assertEqual(c1.status, "committed")
                self.assertEqual(c1.revision, 1)

                # Idempotent replay with same key + digest returns original revision.
                replay = store.commit_batch(
                    batch_key="lot-001",
                    expected_revision=0,
                    new_weight_state=st1,
                    active_count=red.total_active,
                    quarantined_count=0,
                    payload_digest="dig-001",
                    exact_digest=red.exact_digest,
                    reduction_json=zjson,
                )
                self.assertEqual(replay.status, "idempotent_replay")
                self.assertEqual(replay.revision, 1)

                # Stale expected_revision fails optimistic lock inside BEGIN IMMEDIATE.
                conflict = store.commit_batch(
                    batch_key="lot-002",
                    expected_revision=0,
                    new_weight_state=st1,
                    active_count=red.total_active,
                    quarantined_count=0,
                    payload_digest="dig-002",
                    exact_digest=red.exact_digest,
                    reduction_json=zjson,
                )
                self.assertEqual(conflict.status, "conflict")
                self.assertEqual(store.get_head_record().revision, 1)
            finally:
                store.close()

    def test_batch_key_collision_with_different_digest_conflicts(self) -> None:
        store = SilkCkptStore(db_path=":memory:")
        try:
            red, zjson = _sample_reduction()
            st1 = initial_weight_state(weights=(0.99, 1.0, 1.0), revision=1, step_count=1)
            store.commit_batch("dup-k", 0, st1, 2, 0, "digest-A", red.exact_digest, zjson)
            col = store.commit_batch("dup-k", 1, st1, 2, 0, "digest-B", red.exact_digest, zjson)
            self.assertEqual(col.status, "conflict")
        finally:
            store.close()

    def test_rollback_isolates_stale_micro_batch_accumulators(self) -> None:
        store = SilkCkptStore(db_path=":memory:")
        acc = AirflowStepAccService()
        cfg = StepAccConfig()
        try:
            red, zjson = _sample_reduction()
            rec1 = acc.apply_micro_batches(initial_weight_state(), [red], expected_revision=0, config=cfg)
            store.commit_batch("rb-1", 0, rec1.state, 2, 0, "d1", red.exact_digest, zjson)

            # Accumulate pending micro-batch gradients on rev 1 without flushing.
            dirty_state = acc.accumulate_micro_reduction(
                state=store.get_head_state(),
                reduction=red,
                expected_revision=1,
                config=cfg,
            ).state
            self.assertTrue(dirty_state.has_pending_accum())

            # Roll back to genesis revision 0; returned state must have zero pending accum.
            rb = store.rollback_to_revision(0)
            self.assertTrue(rb.ok)
            self.assertEqual(rb.target_revision, 0)
            self.assertEqual(rb.rolled_back_count, 1)
            self.assertFalse(rb.weight_state.has_pending_accum())
            self.assertEqual(rb.weight_state.weights, (1.0, 1.0, 1.0))

            # Re-applying the same reduction from rolled-back state matches clean rev 1 exactly.
            replayed = acc.apply_micro_batches(rb.weight_state, [red], expected_revision=0, config=cfg)
            self.assertTrue(replayed.accepted)
            self.assertEqual(replayed.state.weights, rec1.state.weights)
        finally:
            store.close()

    def test_late_tray_retraction_is_exact_and_idempotent(self) -> None:
        store = SilkCkptStore(db_path=":memory:")
        try:
            red, zjson = _sample_reduction()
            st1 = initial_weight_state(weights=(0.96, 0.97, 1.02), revision=1, step_count=1)
            store.commit_batch("late-1", 0, st1, 2, 0, "d-late", red.exact_digest, zjson)

            ret1 = store.retract_batch(
                batch_key="late-1",
                retracted_weights=(1.0, 1.0, 1.0),
                retracted_active_delta=2,
                retracted_digest="empty-after-retract",
            )
            self.assertEqual(ret1.status, "retracted")
            self.assertEqual(ret1.revision, 2)
            self.assertEqual(store.get_head_record().total_active_trays, 0)

            # Second retraction is idempotent and does not double-subtract.
            ret2 = store.retract_batch("late-1", (1.0, 1.0, 1.0), 2, "empty-after-retract")
            self.assertEqual(ret2.status, "already_retracted")
            self.assertEqual(ret2.revision, 2)
        finally:
            store.close()

    def test_scorch_holds_are_persisted_atomically_with_commit(self) -> None:
        store = SilkCkptStore(db_path=":memory:")
        try:
            red, zjson = _sample_reduction()
            st1 = initial_weight_state(weights=(0.99, 0.99, 1.0), revision=1, step_count=1)
            decisions = (
                TrayGuardDecision("HOT-9", 3, 2, "quarantine", 0.0, 42.5, 0.99, "wet_bulb_scorch_limit"),
                TrayGuardDecision("OK-1", 1, 1, "pass", 1.0, 0.2, 0.01, "nominal"),
            )
            store.commit_batch("hold-b1", 0, st1, 1, 1, "dh1", red.exact_digest, zjson, decisions)
            holds = store.list_scorch_holds()
            self.assertEqual(len(holds), 1)
            self.assertEqual(holds[0].lot_id, "HOT-9")
            self.assertEqual(holds[0].reason, "wet_bulb_scorch_limit")
        finally:
            store.close()

    def test_invalid_rollback_target_rejected_safely(self) -> None:
        store = SilkCkptStore(db_path=":memory:")
        try:
            rb = store.rollback_to_revision(99)
            self.assertFalse(rb.ok)
            self.assertEqual(store.get_head_record().revision, 0)
        finally:
            store.close()

    def test_retract_unknown_batch_returns_not_found(self) -> None:
        store = SilkCkptStore(db_path=":memory:")
        try:
            res = store.retract_batch("missing-key", (1.0, 1.0, 1.0), 1, "none")
            self.assertEqual(res.status, "not_found")
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
