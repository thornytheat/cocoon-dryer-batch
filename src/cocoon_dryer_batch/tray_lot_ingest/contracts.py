"""Typed contracts for cocoon drying tray-lot ingestion and window policies."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class TraySample:
    """Single sensor frame captured from a cocoon drying tray slot."""

    lot_id: str
    tier_id: int
    tray_index: int
    stage_ts: int
    wet_bulb_c: float
    mass_loss_g: float
    airflow_mps: float
    weight_kg: float = 1.0
    is_padding: bool = False
    sensor_ok: bool = True
    profile_rev: int = 1

    def to_dict(self) -> dict[str, Any]:
        """Serialize tray sample to a JSON-compatible dictionary."""
        return {
            "lot_id": self.lot_id,
            "tier_id": self.tier_id,
            "tray_index": self.tray_index,
            "stage_ts": self.stage_ts,
            "wet_bulb_c": self.wet_bulb_c,
            "mass_loss_g": self.mass_loss_g,
            "airflow_mps": self.airflow_mps,
            "weight_kg": self.weight_kg,
            "is_padding": self.is_padding,
            "sensor_ok": self.sensor_ok,
            "profile_rev": self.profile_rev,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TraySample:
        """Construct a TraySample from a raw JSON mapping."""
        return cls(
            lot_id=str(payload["lot_id"]),
            tier_id=int(payload["tier_id"]),
            tray_index=int(payload["tray_index"]),
            stage_ts=int(payload["stage_ts"]),
            wet_bulb_c=float(payload["wet_bulb_c"]),
            mass_loss_g=float(payload["mass_loss_g"]),
            airflow_mps=float(payload["airflow_mps"]),
            weight_kg=float(payload.get("weight_kg", 1.0)),
            is_padding=bool(payload.get("is_padding", False)),
            sensor_ok=bool(payload.get("sensor_ok", True)),
            profile_rev=int(payload.get("profile_rev", 1)),
        )


@dataclass(frozen=True, slots=True)
class IngestWindowPolicy:
    """Causal drying-stage window and masking rules for tray ingestion."""

    cutoff_ts: int
    min_stage_ts: int = 0
    min_weight_kg: float = 0.0
    sentinel_temp_floor_c: float = -90.0
    sentinel_mass_floor_g: float = -1_000_000.0
    deduplicate_keys: bool = True

    def validate(self) -> None:
        """Ensure causal window bounds are logically ordered."""
        if self.cutoff_ts < self.min_stage_ts:
            raise ValueError(
                f"cutoff_ts ({self.cutoff_ts}) cannot precede min_stage_ts ({self.min_stage_ts})"
            )
        if self.min_weight_kg < 0.0:
            raise ValueError("min_weight_kg must be non-negative")


@dataclass(frozen=True, slots=True)
class IngestedLotBatch:
    """Canonicalized, mask-filtered tray batch ready for normalization."""

    batch_key: str
    cutoff_ts: int
    active_samples: tuple[TraySample, ...]
    dropped_future_count: int
    dropped_before_window_count: int
    dropped_masked_count: int
    dropped_invalid_count: int
    dropped_duplicate_count: int
    tier_counts: tuple[tuple[int, int], ...]
    canonical_digest: str

    def total_dropped(self) -> int:
        """Return total number of excluded tray frames."""
        return (
            self.dropped_future_count
            + self.dropped_before_window_count
            + self.dropped_masked_count
            + self.dropped_invalid_count
            + self.dropped_duplicate_count
        )
