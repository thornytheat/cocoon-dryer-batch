"""Public facade for micro-batch drying-curve weight accumulation."""

from .contracts import (
    AccumStepReceipt,
    DryingWeightState,
    StepAccConfig,
)
from .service import (
    AirflowStepAccService,
    compute_decayed_lr,
    compute_l2_norm,
    initial_weight_state,
)

__all__ = [
    "AccumStepReceipt",
    "AirflowStepAccService",
    "DryingWeightState",
    "StepAccConfig",
    "compute_decayed_lr",
    "compute_l2_norm",
    "initial_weight_state",
]
