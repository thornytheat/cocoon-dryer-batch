"""Public facade for moisture drying-curve standardization."""

from .contracts import (
    ChannelMoment,
    NormConfig,
    NormalizedTraySample,
    TierNormProfile,
)
from .service import (
    MoistureCurveNormService,
    compute_shifted_channel_moment,
    compute_stable_heat_weights,
)

__all__ = [
    "ChannelMoment",
    "MoistureCurveNormService",
    "NormConfig",
    "NormalizedTraySample",
    "TierNormProfile",
    "compute_shifted_channel_moment",
    "compute_stable_heat_weights",
]
