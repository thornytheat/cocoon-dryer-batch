"""Typed contracts for topology parity audits and linear-memory probes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class TopologyParityCase:
    """Parity metrics captured for one execution topology against baseline."""

    topology: str
    exact_digest: str
    total_active: int
    mean_wet_bulb_c: float
    mean_mass_loss_g: float
    mean_airflow_mps: float
    weights: tuple[float, float, float]
    max_abs_diff: float
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize parity case to JSON mapping."""
        return {
            "topology": self.topology,
            "exact_digest": self.exact_digest,
            "total_active": self.total_active,
            "mean_wet_bulb_c": self.mean_wet_bulb_c,
            "mean_mass_loss_g": self.mean_mass_loss_g,
            "mean_airflow_mps": self.mean_airflow_mps,
            "weights": list(self.weights),
            "max_abs_diff": self.max_abs_diff,
            "passed": self.passed,
        }


@dataclass(frozen=True, slots=True)
class ParityAuditReport:
    """Aggregate report across all batching, ordering, and padding topologies."""

    baseline_digest: str
    all_passed: bool
    cases: tuple[TopologyParityCase, ...]
    retraction_exact: bool
    rollback_isolated: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize full parity audit report to JSON."""
        return {
            "baseline_digest": self.baseline_digest,
            "all_passed": self.all_passed,
            "retraction_exact": self.retraction_exact,
            "rollback_isolated": self.rollback_isolated,
            "cases": [case.to_dict() for case in self.cases],
        }


@dataclass(frozen=True, slots=True)
class MemoryScaleSample:
    """Single tracemalloc peak measurement at a given tray lot size."""

    item_count: int
    peak_kb: float
    elapsed_ms: float
    bytes_per_item: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize memory scale measurement."""
        return {
            "item_count": self.item_count,
            "peak_kb": round(self.peak_kb, 3),
            "elapsed_ms": round(self.elapsed_ms, 3),
            "bytes_per_item": round(self.bytes_per_item, 2),
        }


@dataclass(frozen=True, slots=True)
class MemoryBaselineReport:
    """Summary of memory scaling behavior across increasing lot sizes."""

    samples: tuple[MemoryScaleSample, ...]
    growth_ratio: float
    linear_ok: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize memory scaling report."""
        return {
            "samples": [s.to_dict() for s in self.samples],
            "growth_ratio": round(self.growth_ratio, 4),
            "linear_ok": self.linear_ok,
        }


@dataclass(frozen=True, slots=True)
class FaultReplaySummary:
    """Combined parity, stale-revision, late-retraction, and rollback probe."""

    parity: ParityAuditReport
    stale_revision_rejected: bool
    late_retraction_exact: bool
    rollback_cleared_stale_accum: bool
    memory_linear_ok: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize fault-replay summary to JSON."""
        return {
            "parity": self.parity.to_dict(),
            "stale_revision_rejected": self.stale_revision_rejected,
            "late_retraction_exact": self.late_retraction_exact,
            "rollback_cleared_stale_accum": self.rollback_cleared_stale_accum,
            "memory_linear_ok": self.memory_linear_ok,
        }
