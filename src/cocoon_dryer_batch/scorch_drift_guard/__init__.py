"""Public facade for scorched-tray outlier attenuation and quarantine gating."""

from .contracts import (
    ScorchGuardPolicy,
    ScorchGuardReport,
    TrayGuardDecision,
)
from .service import (
    ScorchDriftGuardService,
    compute_raw_scorch_score,
    normalize_extreme_scores,
)

__all__ = [
    "ScorchDriftGuardService",
    "ScorchGuardPolicy",
    "ScorchGuardReport",
    "TrayGuardDecision",
    "compute_raw_scorch_score",
    "normalize_extreme_scores",
]
