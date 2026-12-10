"""End-to-end orchestration pipeline for cocoon drying lot alignment."""

from __future__ import annotations

from typing import Any, Sequence

from .airflow_step_acc.contracts import StepAccConfig
from .airflow_step_acc.service import AirflowStepAccService
from .moisture_curve_norm.contracts import NormConfig
from .moisture_curve_norm.service import MoistureCurveNormService
from .oven_zone_reduce.contracts import QuantizedZoneSummary, ReductionScaleConfig
from .oven_zone_reduce.service import OvenZoneReduceService
from .scorch_drift_guard.contracts import ScorchGuardPolicy
from .scorch_drift_guard.service import ScorchDriftGuardService
from .shift_handover.service import ShiftHandoverService
from .silk_ckpt_store.service import SilkCkptStore
from .tray_lot_ingest.contracts import IngestWindowPolicy, TraySample
from .tray_lot_ingest.service import TrayLotIngestService


class CocoonDryerPipeline:
    """Coordinates ingestion, normalization, scorch gating, reduction, and storage."""

    def __init__(
        self, db_path: str = ":memory:", norm_config: NormConfig | None = None,
        reduce_config: ReductionScaleConfig | None = None,
        step_config: StepAccConfig | None = None, guard_policy: ScorchGuardPolicy | None = None,
    ) -> None:
        self.norm_config = norm_config or NormConfig()
        self.reduce_config = reduce_config or ReductionScaleConfig()
        self.step_config = step_config or StepAccConfig()
        self.guard_policy = guard_policy or ScorchGuardPolicy()
        self.ingest_svc = TrayLotIngestService()
        self.norm_svc = MoistureCurveNormService()
        self.guard_svc = ScorchDriftGuardService()
        self.reduce_svc = OvenZoneReduceService()
        self.acc_svc = AirflowStepAccService()
        self.store = SilkCkptStore(db_path=db_path)
        self.shift_handover = ShiftHandoverService(
            store=self.store,
            policy=self.guard_policy,
            reduce_service=self.reduce_svc,
            acc_service=self.acc_svc,
            ingest_service=self.ingest_svc,
            norm_service=self.norm_svc,
            reduce_config=self.reduce_config,
            step_config=self.step_config,
            norm_config=self.norm_config,
        )
        # Short aliases used by the HTTP layer and operator scripts.
        self.shift = self.shift_handover
        self.shift_ledger = self.shift_handover
        self.closure_ledger = self.shift_handover
        self.closure = self.shift_handover
        self._active_zones: dict[int, QuantizedZoneSummary] = {}

    def close(self) -> None:
        self.store.close()

    @staticmethod
    def samples_from_dicts(raw_samples: Sequence[dict[str, Any]]) -> tuple[TraySample, ...]:
        return tuple(TraySample.from_dict(item) for item in raw_samples)

    def _rebuild_active_zones_from_ledger(self) -> dict[int, QuantizedZoneSummary]:
        rebuilt: dict[int, QuantizedZoneSummary] = {}
        for batch in self.store.list_active_batches():
            part_map = self.reduce_svc.deserialize_zone_map(batch.reduction_json)
            rebuilt = self.reduce_svc.merge_maps(rebuilt, part_map)
        return rebuilt

    def commit_tray_lot(
        self, batch_key: str, samples: Sequence[TraySample], cutoff_ts: int,
        expected_revision: int | None = None, micro_batch_size: int = 4,
        operator: str | None = None, shift_key: str | None = None,
        handover_id: str | None = None,
    ) -> dict[str, Any]:
        """Run full causal ingest, norm, scorch guard, exact reduce, and WAL commit."""
        if micro_batch_size <= 0:
            raise ValueError("micro_batch_size must be positive")
        ingested = self.ingest_svc.ingest(samples, IngestWindowPolicy(cutoff_ts=cutoff_ts), batch_key=batch_key)
        normalized, profiles = self.norm_svc.normalize_batch(ingested.active_samples, config=self.norm_config)
        guard_rep = self.guard_svc.evaluate_batch(batch_key, normalized, policy=self.guard_policy)
        if guard_rep.batch_halted:
            # Whole-batch rejection must preserve every per-tray alarm and open
            # a traceable shift handover instead of leaving only a failure line.
            profile_by_key = {
                (item.lot_id, item.tier_id, item.tray_index): item.profile_rev
                for item in ingested.active_samples
            }
            handover_info = self.shift_handover.open_from_halt(
                batch_key=batch_key,
                cutoff_ts=cutoff_ts,
                report=guard_rep,
                profile_by_key=profile_by_key,
                operator=operator,
                shift_key=shift_key,
                handover_id=handover_id,
            )
            return {
                "status": "halted_scorch_guard", "batch_key": batch_key,
                "quarantined_count": guard_rep.quarantined_count, "quarantine_ratio": guard_rep.quarantine_ratio,
                "stale_profile_count": guard_rep.stale_profile_count,
                "decisions": [d.to_dict() for d in guard_rep.decisions],
                "evidence_persisted": True,
                "handover_id": handover_info["handover_id"],
                "handover_status": handover_info["handover"]["status"] if handover_info.get("handover") else None,
                "handover_replayed": handover_info["replayed"],
                "alarm_case_count": handover_info["alarm_count"],
                "shift_handover": handover_info["handover"],
                "shift_alarms": handover_info["alarms"],
            }

        accepted = guard_rep.accepted_samples
        chunks = [accepted[i : i + micro_batch_size] for i in range(0, len(accepted), micro_batch_size)]
        reduction = self.reduce_svc.reduce_tree(chunks, config=self.reduce_config)
        batch_zmap = self.reduce_svc.summarize_partition(accepted, config=self.reduce_config)
        micro_reds = [
            self.reduce_svc.finalize(self.reduce_svc.summarize_partition(c, config=self.reduce_config))
            for c in chunks if c
        ]

        head_state = self.store.get_head_state()
        target_rev = head_state.revision if expected_revision is None else expected_revision
        zjson = self.reduce_svc.serialize_zone_map(batch_zmap)

        if self.store.get_batch(batch_key) is not None:
            replay = self.store.commit_batch(
                batch_key, target_rev, head_state, reduction.total_active, guard_rep.quarantined_count,
                ingested.canonical_digest, reduction.exact_digest, zjson, guard_rep.decisions,
            )
            return {
                "status": replay.status, "batch_key": batch_key, "revision": replay.revision,
                "message": replay.message, "weights": list(replay.weight_state.weights),
                "applied_lr": 0.0, "was_clipped": False,
                "dropped_future_count": ingested.dropped_future_count,
                "dropped_masked_count": ingested.dropped_masked_count,
                "quarantined_count": guard_rep.quarantined_count,
                "attenuated_count": guard_rep.attenuated_count,
                "tier_profile_count": len(profiles), "reduction": reduction.to_summary_dict(),
            }

        if micro_reds:
            acc_rec = self.acc_svc.apply_micro_batches(head_state, micro_reds, target_rev, config=self.step_config)
            if not acc_rec.accepted:
                return {"status": "conflict", "batch_key": batch_key, "revision": head_state.revision, "message": acc_rec.reason}
            cand_state, applied_lr, was_clipped = acc_rec.state, acc_rec.applied_lr, acc_rec.was_clipped
        else:
            cand_state, applied_lr, was_clipped = head_state, 0.0, False

        commit_res = self.store.commit_batch(
            batch_key, target_rev, cand_state, reduction.total_active, guard_rep.quarantined_count,
            ingested.canonical_digest, reduction.exact_digest, zjson, guard_rep.decisions,
        )
        if commit_res.status == "committed":
            self._active_zones = self.reduce_svc.merge_maps(self._active_zones, batch_zmap)

        return {
            "status": commit_res.status, "batch_key": batch_key, "revision": commit_res.revision,
            "message": commit_res.message, "weights": list(commit_res.weight_state.weights),
            "applied_lr": applied_lr, "was_clipped": was_clipped,
            "dropped_future_count": ingested.dropped_future_count,
            "dropped_masked_count": ingested.dropped_masked_count,
            "quarantined_count": guard_rep.quarantined_count,
            "attenuated_count": guard_rep.attenuated_count,
            "tier_profile_count": len(profiles), "reduction": reduction.to_summary_dict(),
        }

    def retract_tray_lot(self, batch_key: str) -> dict[str, Any]:
        """Retract a previously committed lot using exact rational zone subtraction."""
        row = self.store.get_batch(batch_key)
        if row is None:
            return {
                "status": "not_found", "batch_key": batch_key,
                "revision": self.store.get_head_record().revision,
                "message": f"batch_key={batch_key} not found",
            }
        retract_map = self.reduce_svc.deserialize_zone_map(row.reduction_json)
        updated_zones = self.reduce_svc.retract_zone_maps(self._active_zones, retract_map)
        retracted_res = self.reduce_svc.finalize(updated_zones)
        head = self.store.get_head_state()
        if retracted_res.total_active > 0:
            recomp = self.acc_svc.apply_micro_batches(
                self.acc_svc.isolate_on_rollback(0, 0, (1.0, 1.0, 1.0)),
                [retracted_res], 0, config=self.step_config,
            )
            new_weights = recomp.state.weights
        else:
            new_weights = (1.0, 1.0, 1.0)
        res = self.store.retract_batch(batch_key, new_weights, row.active_count, retracted_res.exact_digest)
        if res.status == "retracted":
            self._active_zones = updated_zones
        return {
            "status": res.status, "batch_key": batch_key, "revision": res.revision,
            "weights": list(res.weight_state.weights), "remaining_digest": retracted_res.exact_digest,
            "remaining_active": retracted_res.total_active, "previous_head_revision": head.revision,
            "message": res.message,
        }

    def rollback(self, target_revision: int) -> dict[str, Any]:
        """Roll back checkpoint ledger and drop any stale pending accumulators."""
        res = self.store.rollback_to_revision(target_revision)
        if res.ok:
            self._active_zones = self._rebuild_active_zones_from_ledger()
        return {
            "ok": res.ok, "previous_revision": res.previous_revision,
            "target_revision": res.target_revision, "rolled_back_count": res.rolled_back_count,
            "weights": list(res.weight_state.weights),
            "has_pending_accum": res.weight_state.has_pending_accum(), "message": res.message,
        }

    def get_revisions_snapshot(self) -> dict[str, Any]:
        head = self.store.get_head_record()
        return {
            "head_revision": head.revision, "head_weights": list(head.weights),
            "journal_mode": self.store.journal_mode(),
            "revisions": [r.to_dict() for r in self.store.list_revisions()],
            "scorch_holds": [h.to_dict() for h in self.store.list_scorch_holds()],
            "shift_alarm_summary": self.shift_handover.alarm_summary(),
        }

    # ------------------------------------------------------------------
    # Shift handover / traceable closure ledger facade
    # ------------------------------------------------------------------

    def open_shift_handover(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Open (or idempotently replay) a shift handover with per-tray alarms."""
        return self.shift_handover.open_handover(payload)

    def submit_shift_return(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Apply an idempotent staged rectification return (分批回传)."""
        return self.shift_handover.submit_return(payload).to_dict()

    def get_shift_handover(self, ref: str) -> dict[str, Any] | None:
        record = self.shift_handover.get_handover(ref)
        return record.to_dict() if record is not None else None

    def list_shift_handovers(self, status: str | None = None, limit: int = 100,
                             offset: int = 0) -> dict[str, Any]:
        return self.shift_handover.list_handovers(status=status, limit=limit, offset=offset).to_dict()

    def query_shift_alarms(self, **filters: Any) -> dict[str, Any]:
        return self.shift_handover.query_alarms(**filters).to_dict()

    def query_shift_closures(self, **filters: Any) -> dict[str, Any]:
        return self.shift_handover.query_closures(**filters).to_dict()

    def stream_shift_alarms(self, **filters: Any):
        return self.shift_handover.stream_alarm_cases(**filters)

    def finalize_shift_handover(self, ref: str) -> dict[str, Any]:
        return self.shift_handover.finalize_handover(ref)

    def shift_alarm_summary(self, handover_id: str | None = None) -> dict[str, Any]:
        return self.shift_handover.alarm_summary(handover_id)
