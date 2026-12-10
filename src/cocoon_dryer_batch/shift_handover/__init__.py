"""Public facade for the shift handover traceable alarm-closure ledger."""

from .contracts import (
    ACTION_CLOSE_QUALIFIED,
    ACTION_CLOSE_REJECTED,
    ACTION_HOLD_INVALID_PROCESS,
    ACTION_REAFFIRM,
    ACTION_TRANSFER_REBAKE,
    CASE_CLOSED_QUALIFIED,
    CASE_CLOSED_REJECTED,
    CASE_OPEN,
    HANDOVER_COMPLETED_REBAKE,
    HANDOVER_COMPLETED_REUSE,
    HANDOVER_RECTIFYING,
    HANDOVER_REJECTED,
    ROUTING_CREATE_REBAKE,
    ROUTING_PENDING,
    ROUTING_REUSE_ORIGINAL,
    VERDICT_QUALIFIED,
    VERDICT_REJECTED,
    AlarmCase,
    AlarmMemoryReport,
    ClosureEntry,
    HandoverRecord,
    PageResult,
    ReturnItemOutcome,
    ReturnReceipt,
    RoutingDecision,
    build_tray_key,
    canonical_json_digest,
    decide_routing,
    normalize_verdict,
)
from .service import ShiftHandoverConflict, ShiftHandoverError, ShiftHandoverService

# Semantic aliases so callers may name the ledger service after its core job.
ShiftLedgerService = ShiftHandoverService
HandoverClosureService = ShiftHandoverService
ClosureLedgerService = ShiftHandoverService
AlarmClosureService = ShiftHandoverService
ShiftClosureLedger = ShiftHandoverService

# Record/Page aliases for alternate vocabulary (case/record/page naming).
ClosureRecord = ClosureEntry
AlarmRecord = AlarmCase
Handover = HandoverRecord
ShiftReturnReceipt = ReturnReceipt
ClosurePage = PageResult
AlarmPage = PageResult

__all__ = [
    "ACTION_CLOSE_QUALIFIED",
    "ACTION_CLOSE_REJECTED",
    "ACTION_HOLD_INVALID_PROCESS",
    "ACTION_REAFFIRM",
    "ACTION_TRANSFER_REBAKE",
    "AlarmCase",
    "AlarmClosureService",
    "AlarmMemoryReport",
    "AlarmPage",
    "AlarmRecord",
    "CASE_CLOSED_QUALIFIED",
    "CASE_CLOSED_REJECTED",
    "CASE_OPEN",
    "ClosureEntry",
    "ClosureLedgerService",
    "ClosurePage",
    "ClosureRecord",
    "HANDOVER_COMPLETED_REBAKE",
    "HANDOVER_COMPLETED_REUSE",
    "HANDOVER_RECTIFYING",
    "HANDOVER_REJECTED",
    "Handover",
    "HandoverClosureService",
    "HandoverRecord",
    "PageResult",
    "ROUTING_CREATE_REBAKE",
    "ROUTING_PENDING",
    "ROUTING_REUSE_ORIGINAL",
    "ReturnItemOutcome",
    "ReturnReceipt",
    "RoutingDecision",
    "ShiftClosureLedger",
    "ShiftHandoverConflict",
    "ShiftHandoverError",
    "ShiftHandoverService",
    "ShiftLedgerService",
    "ShiftReturnReceipt",
    "VERDICT_QUALIFIED",
    "VERDICT_REJECTED",
    "build_tray_key",
    "canonical_json_digest",
    "decide_routing",
    "normalize_verdict",
]
