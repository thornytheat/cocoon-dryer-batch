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
