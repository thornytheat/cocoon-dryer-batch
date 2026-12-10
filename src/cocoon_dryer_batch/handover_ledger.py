"""Convenience alias module: handover ledger (交班台账/销案账) entry point."""

from .shift_handover import (
    AlarmCase,
    ClosureEntry,
    HandoverRecord,
    ReturnReceipt,
    RoutingDecision,
    ShiftHandoverConflict,
    ShiftHandoverError,
    ShiftHandoverService,
    ShiftLedgerService,
    decide_routing,
)

HandoverLedgerService = ShiftHandoverService
HandoverService = ShiftHandoverService

__all__ = [
    "AlarmCase",
    "ClosureEntry",
    "HandoverLedgerService",
    "HandoverRecord",
    "HandoverService",
    "ReturnReceipt",
    "RoutingDecision",
    "ShiftHandoverConflict",
    "ShiftHandoverError",
    "ShiftHandoverService",
    "ShiftLedgerService",
    "decide_routing",
]
