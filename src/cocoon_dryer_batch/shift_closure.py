"""Convenience alias module for the shift-closure workflow."""

from .shift_handover import (
    AlarmCase,
    ClosureEntry,
    ReturnReceipt,
    RoutingDecision,
    ShiftHandoverService,
    ShiftLedgerService,
    decide_routing,
    normalize_verdict,
)

ShiftClosureService = ShiftHandoverService
ShiftClosureLedger = ShiftHandoverService

__all__ = [
    "AlarmCase",
    "ClosureEntry",
    "ReturnReceipt",
    "RoutingDecision",
    "ShiftClosureLedger",
    "ShiftClosureService",
    "ShiftHandoverService",
    "ShiftLedgerService",
    "decide_routing",
    "normalize_verdict",
]
