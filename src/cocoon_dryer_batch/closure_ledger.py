"""Convenience alias module for the traceable closure ledger (销案账)."""

from .shift_handover import (
    AlarmCase,
    ClosureEntry,
    ClosureLedgerService,
    HandoverRecord,
    ReturnReceipt,
    RoutingDecision,
    ShiftHandoverService,
    decide_routing,
)

ClosureLedger = ClosureLedgerService
ClosureService = ShiftHandoverService
AlarmClosureService = ShiftHandoverService

__all__ = [
    "AlarmCase",
    "AlarmClosureService",
    "ClosureEntry",
    "ClosureLedger",
    "ClosureLedgerService",
    "ClosureService",
    "HandoverRecord",
    "ReturnReceipt",
    "RoutingDecision",
    "ShiftHandoverService",
    "decide_routing",
]
