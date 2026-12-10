"""Public facade for exact quantized multi-tier oven zone reduction."""

from .contracts import (
    OvenReductionResult,
    QuantizedZoneSummary,
    ReductionScaleConfig,
)
from .service import (
    OvenZoneReduceService,
    fraction_to_pair,
    pair_to_fraction,
    quantize_fraction,
)

__all__ = [
    "OvenReductionResult",
    "OvenZoneReduceService",
    "QuantizedZoneSummary",
    "ReductionScaleConfig",
    "fraction_to_pair",
    "pair_to_fraction",
    "quantize_fraction",
]
