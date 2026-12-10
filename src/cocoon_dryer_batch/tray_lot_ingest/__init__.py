"""Public facade for cocoon drying tray-lot ingestion."""

from .contracts import (
    IngestedLotBatch,
    IngestWindowPolicy,
    TraySample,
)
from .service import (
    TrayLotIngestService,
    build_canonical_key,
    inject_padding_trays,
    partition_by_tier,
    split_micro_batches,
)

__all__ = [
    "IngestWindowPolicy",
    "IngestedLotBatch",
    "TrayLotIngestService",
    "TraySample",
    "build_canonical_key",
    "inject_padding_trays",
    "partition_by_tier",
    "split_micro_batches",
]
