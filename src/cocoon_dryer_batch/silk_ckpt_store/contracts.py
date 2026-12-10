"""Typed contracts for transactional SQLite WAL dryer checkpoint storage."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ..airflow_step_acc.contracts import DryingWeightState


@dataclass(frozen=True, slots=True)
class DryerRevisionRecord:
    """Immutable snapshot of committed drying weights and exact reduction digest."""

    revision: int
    step_count: int
    weights: tuple[float, float, float]
    total_active_trays: int
    exact_digest: str
    created_at: float
    parent_revision: int
    status: str

    def to_dict(self) -> dict[str, Any]:
        """Convert revision record to JSON-compatible mapping."""
        return {
            "revision": self.revision,
            "step_count": self.step_count,
            "weights": list(self.weights),
            "total_active_trays": self.total_active_trays,
            "exact_digest": self.exact_digest,
            "created_at": self.created_at,
            "parent_revision": self.parent_revision,
            "status": self.status,
        }


@dataclass(frozen=True, slots=True)
class TrayBatchLedgerRow:
    """Idempotent ledger entry tracking each committed or retracted tray batch."""

    batch_key: str
    revision: int
    status: str
    active_count: int
    quarantined_count: int
    payload_digest: str
    reduction_json: str
    committed_at: float


@dataclass(frozen=True, slots=True)
class ScorchHoldRow:
    """Persisted record of a quarantined or stale-profile cocoon tray."""

    hold_id: int
    batch_key: str
    lot_id: str
    tier_id: int
    tray_index: int
    risk_score: float
    reason: str
    created_at: float
    status: str = "open"
    handover_id: str = ""
    closed_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert scorch hold row to JSON-compatible mapping."""
        return {
            "hold_id": self.hold_id,
            "batch_key": self.batch_key,
            "lot_id": self.lot_id,
            "tier_id": self.tier_id,
            "tray_index": self.tray_index,
            "risk_score": self.risk_score,
            "reason": self.reason,
            "created_at": self.created_at,
            "status": self.status,
            "handover_id": self.handover_id,
            "closed_at": self.closed_at,
        }


@dataclass(frozen=True, slots=True)
class CommitResult:
    """Result of an optimistic-locked idempotent tray-batch commit."""

    status: str
    revision: int
    batch_key: str
    weight_state: DryingWeightState
    message: str


@dataclass(frozen=True, slots=True)
class RollbackResult:
    """Result of rolling back dryer head revision with accumulator isolation."""

    ok: bool
    previous_revision: int
    target_revision: int
    rolled_back_count: int
    weight_state: DryingWeightState
    message: str


@dataclass(frozen=True, slots=True)
class RetractResult:
    """Result of retracting a late tray lot from the committed ledger."""

    status: str
    batch_key: str
    revision: int
    weight_state: DryingWeightState
    message: str


# ---------------------------------------------------------------------------
# Shift handover / traceable alarm-closure ledger (Phase-3 shift 销案账)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ShiftHandoverRow:
    """Persisted shift handover (交班台账) record.

    A handover is opened when a tray lot is rejected (whole-batch scorch halt
    or an explicit shift entry).  ``record_kind='rebake'`` rows are separate
    re-baking records linked back to the original handover.
    """

    handover_id: str
    shift_key: str
    source_batch_key: str
    lot_id: str
    status: str
    record_kind: str
    parent_handover_id: str
    governing_profile_rev: int
    expected_profile_rev: int
    cutoff_ts: int
    alarm_total: int
    open_count: int
    closed_qualified_count: int
    closed_rejected_count: int
    invalid_process_count: int
    return_count: int
    coverage_complete: bool
    routing_decision: str
    routed_handover_id: str
    master_batch_key: str
    master_revision: int
    operator: str
    note: str
    payload_digest: str
    created_at: float
    updated_at: float
    finalized_at: float | None

    def to_dict(self) -> dict[str, Any]:
        """Convert handover row to a JSON-compatible mapping."""
        return {
            "handover_id": self.handover_id,
            "shift_key": self.shift_key,
            "source_batch_key": self.source_batch_key,
            "lot_id": self.lot_id,
            "status": self.status,
            "record_kind": self.record_kind,
            "parent_handover_id": self.parent_handover_id,
            "governing_profile_rev": self.governing_profile_rev,
            "expected_profile_rev": self.expected_profile_rev,
            "cutoff_ts": self.cutoff_ts,
            "alarm_total": self.alarm_total,
            "open_count": self.open_count,
            "closed_qualified_count": self.closed_qualified_count,
            "closed_rejected_count": self.closed_rejected_count,
            "invalid_process_count": self.invalid_process_count,
            "return_count": self.return_count,
            "coverage_complete": self.coverage_complete,
            "routing_decision": self.routing_decision,
            "routed_handover_id": self.routed_handover_id,
            "master_batch_key": self.master_batch_key,
            "master_revision": self.master_revision,
            "operator": self.operator,
            "note": self.note,
            "payload_digest": self.payload_digest,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finalized_at": self.finalized_at,
        }


@dataclass(frozen=True, slots=True)
class AlarmCaseRow:
    """One traceable per-tray alarm case (逐盘告警销案案)."""

    case_id: int
    handover_id: str
    source_batch_key: str
    legacy_hold_id: int | None
    lot_id: str
    tier_id: int
    tray_index: int
    tray_key: str
    alarm_kind: str
    reason: str
    risk_score: float
    origin_profile_rev: int
    status: str
    closure_id: int | None
    first_seen_at: float
    closed_at: float | None

    def to_dict(self) -> dict[str, Any]:
        """Convert alarm case row to a JSON-compatible mapping."""
        return {
            "case_id": self.case_id,
            "handover_id": self.handover_id,
            "source_batch_key": self.source_batch_key,
            "legacy_hold_id": self.legacy_hold_id,
            "lot_id": self.lot_id,
            "tier_id": self.tier_id,
            "tray_index": self.tray_index,
            "tray_key": self.tray_key,
            "alarm_kind": self.alarm_kind,
            "reason": self.reason,
            "risk_score": self.risk_score,
            "origin_profile_rev": self.origin_profile_rev,
            "status": self.status,
            "closure_id": self.closure_id,
            "first_seen_at": self.first_seen_at,
            "closed_at": self.closed_at,
        }


@dataclass(frozen=True, slots=True)
class RectificationReturnRow:
    """An idempotent staged rectification return (分批回传)."""

    return_id: str
    handover_id: str
    rebake_handover_id: str
    seq: int
    profile_rev: int
    process_valid: bool
    reviewer: str
    item_count: int
    qualified_count: int
    rejected_count: int
    invalid_count: int
    payload_digest: str
    status: str
    coverage_complete: bool
    routing_decision: str
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        """Convert return row to a JSON-compatible mapping."""
        return {
            "return_id": self.return_id,
            "handover_id": self.handover_id,
            "rebake_handover_id": self.rebake_handover_id,
            "seq": self.seq,
            "profile_rev": self.profile_rev,
            "process_valid": self.process_valid,
            "reviewer": self.reviewer,
            "item_count": self.item_count,
            "qualified_count": self.qualified_count,
            "rejected_count": self.rejected_count,
            "invalid_count": self.invalid_count,
            "payload_digest": self.payload_digest,
            "status": self.status,
            "coverage_complete": self.coverage_complete,
            "routing_decision": self.routing_decision,
            "created_at": self.created_at,
        }


@dataclass(frozen=True, slots=True)
class ClosureLedgerRow:
    """Append-only closure-ledger event (销案账流水)."""

    closure_id: int
    return_id: str
    handover_id: str
    case_id: int
    tray_key: str
    item_seq: int
    verdict: str
    review_profile_rev: int
    process_valid: bool
    action: str
    before_status: str
    after_status: str
    closure_kind: str
    reviewer: str
    detail_json: str
    payload_digest: str
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        """Convert closure ledger row to a JSON-compatible mapping."""
        return {
            "closure_id": self.closure_id,
            "return_id": self.return_id,
            "handover_id": self.handover_id,
            "case_id": self.case_id,
            "tray_key": self.tray_key,
            "item_seq": self.item_seq,
            "verdict": self.verdict,
            "review_profile_rev": self.review_profile_rev,
            "process_valid": self.process_valid,
            "action": self.action,
            "before_status": self.before_status,
            "after_status": self.after_status,
            "closure_kind": self.closure_kind,
            "reviewer": self.reviewer,
            "detail": _safe_json_loads(self.detail_json),
            "payload_digest": self.payload_digest,
            "created_at": self.created_at,
        }


def _safe_json_loads(raw: str) -> Any:
    """Best-effort decode of a stored detail JSON string."""
    import json

    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return {}


@dataclass(frozen=True, slots=True)
class OpenHandoverResult:
    """Outcome of opening a shift handover with its per-tray alarms."""

    status: str
    handover: ShiftHandoverRow | None
    cases: tuple[AlarmCaseRow, ...]
    message: str


@dataclass(frozen=True, slots=True)
class ClosureEventSpec:
    """One closure-ledger event to apply inside a return transaction."""

    return_id: str
    tray_key: str
    item_seq: int
    verdict: str
    review_profile_rev: int
    process_valid: bool
    action: str
    before_status: str
    after_status: str
    closure_kind: str
    reviewer: str
    detail_json: str
    payload_digest: str
    case_id: int = 0
    update_case: bool = False
    closed_at: float | None = None


@dataclass(frozen=True, slots=True)
class HandoverPatchSpec:
    """Counter deltas and optional finalization fields for a handover."""

    handover_id: str
    open_delta: int = 0
    qualified_delta: int = 0
    rejected_delta: int = 0
    invalid_delta: int = 0
    return_delta: int = 1
    status: str | None = None
    coverage_complete: bool | None = None
    routing_decision: str | None = None
    routed_handover_id: str | None = None
    master_batch_key: str | None = None
    finalized_at: float | None = None
    updated_at: float = 0.0


@dataclass(frozen=True, slots=True)
class AdmissionSpec:
    """Master-ledger admission of qualified rectified trays (总账)."""

    batch_key: str
    expected_revision: int
    weight_state: DryingWeightState
    active_count: int
    payload_digest: str
    exact_digest: str
    reduction_json: str


@dataclass(frozen=True, slots=True)
class RebakeHandoverSpec:
    """A separate re-baking handover record created by routing decision."""

    handover_id: str
    shift_key: str
    source_batch_key: str
    lot_id: str
    operator: str
    note: str
    governing_profile_rev: int
    expected_profile_rev: int
    cutoff_ts: int
    payload_digest: str
    created_at: float
    qualified_count: int = 0


@dataclass(frozen=True, slots=True)
class ReturnRowSpec:
    """Rectification-return row to insert atomically with its events."""

    return_id: str
    handover_id: str
    rebake_handover_id: str
    seq: int
    profile_rev: int
    process_valid: bool
    reviewer: str
    item_count: int
    qualified_count: int
    rejected_count: int
    invalid_count: int
    payload_digest: str
    status: str
    coverage_complete: bool
    routing_decision: str
    created_at: float


@dataclass(frozen=True, slots=True)
class ReturnApplyPlan:
    """Atomic plan applying one staged return and optional routing/finalization."""

    return_row: ReturnRowSpec | None
    closure_events: tuple[ClosureEventSpec, ...]
    handover_patch: HandoverPatchSpec
    admission: AdmissionSpec | None = None
    rebake_handover: RebakeHandoverSpec | None = None
    transfer_events: tuple[ClosureEventSpec, ...] = ()
    close_legacy_hold_ids: tuple[int, ...] = ()
    legacy_closed_at: float | None = None


@dataclass(frozen=True, slots=True)
class ReturnApplyResult:
    """Result of applying a :class:`ReturnApplyPlan` in one transaction."""

    status: str
    return_id: str
    admission_revision: int | None
    handover: ShiftHandoverRow | None
    closure_ids: tuple[int, ...]
    message: str
