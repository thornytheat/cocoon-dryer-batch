"""Convenience alias module for per-tray alarm closure (逐盘告警销案)."""

from .shift_handover import (
    AlarmCase,
    AlarmMemoryReport,
    ClosureEntry,
    AlarmClosureService,
    ShiftHandoverService,
    decide_routing,
)

AlarmClosureLedgerService = ShiftHandoverService
AlarmQueryService = ShiftHandoverService

__all__ = [
    "AlarmCase",
    "AlarmClosureLedgerService",
    "AlarmClosureService",
    "AlarmMemoryReport",
    "AlarmQueryService",
    "ClosureEntry",
    "ShiftHandoverService",
    "decide_routing",
]
