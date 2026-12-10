"""Typed contracts for the shift handover traceable alarm-closure ledger.

The workflow modelled here closes the audit loop opened by a whole-batch
scorch rejection:

* a rejected shift lot is registered as a :class:`HandoverRecord` and every
  per-tray alarm is persisted as an :class:`AlarmCaseRecord` (no evidence is
  dropped);
* rectification results arrive as idempotent staged returns
  (:class:`ReturnReceipt`) whose per-tray verdicts append
  :class:`ClosureEntryRecord` rows to an append-only 销案账;
* unreviewed trays and trays reviewed under a stale/old process stay open;
* once coverage is complete under a valid process, qualified trays are admitted
  to the master ledger (总账) and open alarms reach zero;
* the system routes the settlement to either the original handover
  (``reuse_original_handover``) or a separate re-bake record
  (``create_rebake_record``) based on coverage and process validity.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Iterator, Sequence


# ---------------------------------------------------------------------------
# Status / action vocabulary
# ---------------------------------------------------------------------------

HANDOVER_REJECTED = "rejected"
HANDOVER_OPEN = "open"
HANDOVER_RECTIFYING = "rectifying"
HANDOVER_COMPLETED_REUSE = "completed_reuse"
HANDOVER_COMPLETED_REBAKE = "completed_rebake"
HANDOVER_CLOSED = "closed"

CASE_OPEN = "open"
CASE_CLOSED_QUALIFIED = "closed_qualified"
CASE_CLOSED_REJECTED = "closed_rejected"

ACTION_CLOSE_QUALIFIED = "close_qualified"
ACTION_CLOSE_REJECTED = "close_rejected"
ACTION_HOLD_INVALID_PROCESS = "hold_invalid_process"
ACTION_REAFFIRM = "reaffirm_review"
ACTION_UNRELATED = "unrelated_tray"
ACTION_TRANSFER_REBAKE = "transfer_to_rebake"

ROUTING_PENDING = "pending"
ROUTING_REUSE_ORIGINAL = "reuse_original_handover"
ROUTING_CREATE_REBAKE = "create_rebake_record"

VERDICT_QUALIFIED = "qualified"
VERDICT_REJECTED = "rejected"

_QUALIFIED_TOKENS = {
    "qualified", "qualify", "qualified_ok", "pass", "passed", "ok", "okay",
    "good", "accepted", "verified", "confirmed", "confirmed_ok", "reviewed_ok",
    "normal", "nominal", "合格", "已合格", "复验合格", "复核合格", "通过",
}
_REJECTED_TOKENS = {
    "rejected", "reject", "fail", "failed", "ng", "bad", "scorched",
    "still_scorched", "charred", "burnt", "unqualified", "not_qualified",
    "disqualified", "不合格", "仍不合格", "仍焦化", "焦化", "烧焦", "报废",
    "维持拒收", "拒收",
}


def build_tray_key(lot_id: str, tier_id: int, tray_index: int) -> str:
    """Build the stable per-tray identity used across alarms and closures."""
    return f"{lot_id}|t{int(tier_id)}|i{int(tray_index)}"


def normalize_verdict(raw: Any) -> str:
    """Map heterogeneous operator verdict tokens to ``qualified``/``rejected``.

    Accepts English workflow tokens and Chinese shift-book vocabulary so that
    staged returns from the shop-floor entry can be expressed either way.
    """
    if raw is None:
        raise ValueError("verdict is required")
    token = str(raw).strip().lower().replace(" ", "_").replace("-", "_")
    if token in _QUALIFIED_TOKENS:
        return VERDICT_QUALIFIED
    if token in _REJECTED_TOKENS:
        return VERDICT_REJECTED
    # Tolerate compound values such as "qualified_after_rebake".
    if "qualified" in token or "pass" in token or "合格" in token:
        return VERDICT_QUALIFIED
    if "reject" in token or "fail" in token or "scorch" in token or "不合格" in token:
        return VERDICT_REJECTED
    raise ValueError(f"unrecognised tray review verdict: {raw!r}")


def canonical_json_digest(payload: Any) -> str:
    """Stable SHA-256 digest over a JSON-compatible payload (order invariant)."""
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        default=_json_default,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _json_default(value: Any) -> Any:
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if isinstance(value, (set, frozenset)):
        return sorted(value, key=repr)
    if isinstance(value, (tuple, list)):
        return list(value)
    raise TypeError(f"payload is not JSON serializable: {type(value)!r}")


@dataclass(frozen=True, slots=True)
class RoutingDecision:
    """System routing outcome for a handover once a return is evaluated."""

    mode: str
    coverage_complete: bool
    process_valid: bool
    same_process: bool
    rebake_requested: bool
    open_count: int
    alarm_total: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize routing decision for API/CLI responses."""
        return {
            "decision": self.mode,
            "mode": self.mode,
            "coverage_complete": self.coverage_complete,
            "process_valid": self.process_valid,
            "same_process": self.same_process,
            "rebake_requested": self.rebake_requested,
            "open_alarm_count": self.open_count,
            "alarm_total": self.alarm_total,
            "reason": self.reason,
        }


def decide_routing(
    *,
    coverage_complete: bool,
    process_valid: bool,
    same_process: bool,
    rebake_requested: bool,
    open_count: int = 0,
    alarm_total: int = 0,
) -> RoutingDecision:
    """Decide whether settlement reuses the original handover or opens a re-bake record.

    Truth table (the system, not the caller, owns the decision):

    * coverage incomplete or an outstanding old/invalid-process tray remains ->
      ``pending``: the original 交班 stays the live record and staged returns
      keep accumulating; the batch is never permanently locked;
    * full coverage + valid process + same governing process and no explicit
      re-bake run -> ``reuse_original_handover``: the traceable closure account
      is settled on the original 交班 and qualified trays enter the master
      ledger under it;
    * full coverage + valid process but the rectification runs under a changed
      process or is flagged as a dedicated re-bake ->
      ``create_rebake_record``: a linked 复烘记录 is created and the qualified
      re-baked trays enter the master ledger under that record.
    """
    if not coverage_complete or open_count > 0 or not process_valid:
        return RoutingDecision(
            mode=ROUTING_PENDING, coverage_complete=bool(coverage_complete),
            process_valid=bool(process_valid), same_process=bool(same_process),
            rebake_requested=bool(rebake_requested), open_count=int(open_count),
            alarm_total=int(alarm_total),
            reason=(
                "coverage incomplete or old/invalid-process trays still open; "
                "original shift handover remains active for staged returns"
            ),
        )
    if rebake_requested or not same_process:
        return RoutingDecision(
            mode=ROUTING_CREATE_REBAKE, coverage_complete=True, process_valid=True,
            same_process=bool(same_process), rebake_requested=bool(rebake_requested),
            open_count=0, alarm_total=int(alarm_total),
            reason=(
                "full valid coverage but rectification uses a changed process or a "
                "dedicated re-bake run; system opens a linked re-bake record"
            ),
        )
    return RoutingDecision(
        mode=ROUTING_REUSE_ORIGINAL, coverage_complete=True, process_valid=True,
        same_process=True, rebake_requested=False, open_count=0,
        alarm_total=int(alarm_total),
        reason="full coverage under the original valid process; close on the original handover",
    )


# ---------------------------------------------------------------------------
# Domain records (JSON views of persisted rows)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HandoverRecord:
    """Domain view of a shift handover with its closure progress."""

    handover_id: str
    shift_key: str
    source_batch_key: str
    lot_id: str
    status: str
    record_kind: str
    parent_handover_id: str
    governing_profile_rev: int
    expected_profile_rev: int
    cutoff_ts: int
    alarm_total: int
    open_count: int
    closed_qualified_count: int
    closed_rejected_count: int
    invalid_process_count: int
    return_count: int
    coverage_complete: bool
    routing_decision: str
    routed_handover_id: str
    master_batch_key: str
    master_revision: int
    operator: str
    note: str
    payload_digest: str
    created_at: float
    updated_at: float
    finalized_at: float | None

    @classmethod
    def from_row(cls, row: Any) -> "HandoverRecord":
        """Build a domain record from a :class:`ShiftHandoverRow`."""
        return cls(**{f.name: getattr(row, f.name) for f in cls.__dataclass_fields__.values()})

    def to_dict(self) -> dict[str, Any]:
        """Serialize the handover and derived closure state."""
        data = {f.name: getattr(self, f.name) for f in self.__dataclass_fields__.values()}
        data["coverage_ratio"] = (
            round((self.alarm_total - self.open_count) / self.alarm_total, 6)
            if self.alarm_total else 1.0
        )
        data["closure_account"] = {
            "total_alarms": self.alarm_total,
            "open": self.open_count,
            "closed_qualified": self.closed_qualified_count,
            "closed_rejected": self.closed_rejected_count,
            "invalid_process_events": self.invalid_process_count,
            "returns_received": self.return_count,
            "coverage_complete": self.coverage_complete,
            "alarm_cleared": self.open_count == 0 and self.alarm_total > 0,
        }
        return data


@dataclass(frozen=True, slots=True)
class AlarmCase:
    """Domain view of one per-tray alarm case."""

    case_id: int
    handover_id: str
    source_batch_key: str
    lot_id: str
    tier_id: int
    tray_index: int
    tray_key: str
    alarm_kind: str
    reason: str
    risk_score: float
    origin_profile_rev: int
    status: str
    closure_id: int | None
    first_seen_at: float
    closed_at: float | None

    @classmethod
    def from_row(cls, row: Any) -> "AlarmCase":
        """Build from an :class:`AlarmCaseRow`."""
        return cls(
            case_id=row.case_id, handover_id=row.handover_id,
            source_batch_key=row.source_batch_key, lot_id=row.lot_id,
            tier_id=row.tier_id, tray_index=row.tray_index, tray_key=row.tray_key,
            alarm_kind=row.alarm_kind, reason=row.reason, risk_score=row.risk_score,
            origin_profile_rev=row.origin_profile_rev, status=row.status,
            closure_id=row.closure_id, first_seen_at=row.first_seen_at,
            closed_at=row.closed_at,
        )

    def to_dict(self) -> dict[str, Any]:
        """JSON-compatible alarm case representation."""
        return {f.name: getattr(self, f.name) for f in self.__dataclass_fields__.values()}


@dataclass(frozen=True, slots=True)
class ClosureEntry:
    """Domain view of one append-only 销案账 event."""

    closure_id: int
    return_id: str
    handover_id: str
    case_id: int
    tray_key: str
    item_seq: int
    verdict: str
    review_profile_rev: int
    process_valid: bool
    action: str
    before_status: str
    after_status: str
    closure_kind: str
    reviewer: str
    detail: dict[str, Any] = field(default_factory=dict)
    payload_digest: str = ""
    created_at: float = 0.0

    @classmethod
    def from_row(cls, row: Any) -> "ClosureEntry":
        """Build from a :class:`ClosureLedgerRow`."""
        import json

        try:
            detail = json.loads(row.detail_json)
        except (TypeError, ValueError):
            detail = {}
        return cls(
            closure_id=row.closure_id, return_id=row.return_id,
            handover_id=row.handover_id, case_id=row.case_id, tray_key=row.tray_key,
            item_seq=row.item_seq, verdict=row.verdict,
            review_profile_rev=row.review_profile_rev, process_valid=row.process_valid,
            action=row.action, before_status=row.before_status, after_status=row.after_status,
            closure_kind=row.closure_kind, reviewer=row.reviewer, detail=detail,
            payload_digest=row.payload_digest, created_at=row.created_at,
        )

    def to_dict(self) -> dict[str, Any]:
        """JSON-compatible closure ledger entry."""
        return {f.name: getattr(self, f.name) for f in self.__dataclass_fields__.values()}


@dataclass(frozen=True, slots=True)
class PageResult:
    """One keyset page of ledger rows plus paging metadata."""

    items: tuple[Any, ...]
    next_cursor: int | None
    has_more: bool
    total: int
    limit: int
    cursor: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize page with typed item dictionaries."""
        return {
            "items": [item.to_dict() for item in self.items],
            "next_cursor": self.next_cursor,
            "has_more": self.has_more,
            "total": self.total,
            "limit": self.limit,
            "cursor": self.cursor,
        }


@dataclass(frozen=True, slots=True)
class ReturnItemOutcome:
    """Per-tray outcome of one return item."""

    tray_key: str
    lot_id: str
    tier_id: int
    tray_index: int
    verdict: str | None
    profile_rev: int
    process_valid: bool
    case_id: int | None
    action: str
    before_status: str
    after_status: str
    closure_id: int | None = None
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        """JSON-compatible per-item outcome."""
        return {f.name: getattr(self, f.name) for f in self.__dataclass_fields__.values()}


@dataclass(frozen=True, slots=True)
class ReturnReceipt:
    """Result of submitting one staged rectification return."""

    status: str
    return_id: str
    handover_id: str
    applied: bool
    replayed: bool
    item_count: int
    qualified_count: int
    rejected_count: int
    invalid_count: int
    unknown_count: int
    reaffirmed_count: int
    appended_closures: int
    alarm_total: int
    open_alarm_count: int
    coverage_complete: bool
    routing: RoutingDecision
    handover_status: str
    handover: HandoverRecord | None
    master_ledger: dict[str, Any] | None
    rebake_handover_id: str | None
    items: tuple[ReturnItemOutcome, ...]
    message: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize the full return receipt for HTTP/CLI consumers."""
        return {
            "status": self.status,
            "return_id": self.return_id,
            "handover_id": self.handover_id,
            "applied": self.applied,
            "replayed": self.replayed,
            "item_count": self.item_count,
            "qualified_count": self.qualified_count,
            "rejected_count": self.rejected_count,
            "invalid_count": self.invalid_count,
            "unknown_count": self.unknown_count,
            "reaffirmed_count": self.reaffirmed_count,
            "appended_closures": self.appended_closures,
            "alarm_total": self.alarm_total,
            "open_alarm_count": self.open_alarm_count,
            "coverage_complete": self.coverage_complete,
            "routing": self.routing.to_dict(),
            "routing_decision": self.routing.mode,
            "handover_status": self.handover_status,
            "handover": self.handover.to_dict() if self.handover is not None else None,
            "master_ledger": self.master_ledger,
            "rebake_handover_id": self.rebake_handover_id,
            "items": [item.to_dict() for item in self.items],
            "message": self.message,
        }


@dataclass(frozen=True, slots=True)
class AlarmMemoryReport:
    """Memory-bounded streaming query probe across growing history sizes."""

    sizes: tuple[int, ...]
    page_size: int
    peak_kb_by_size: dict[int, float]
    scanned_by_size: dict[int, int]
    growth_ratio: float
    bounded_ok: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize memory probe report."""
        return {
            "command": "shift-memory-probe",
            "sizes": list(self.sizes),
            "page_size": self.page_size,
            "peak_kb_by_size": {str(k): round(v, 2) for k, v in self.peak_kb_by_size.items()},
            "scanned_by_size": {str(k): v for k, v in self.scanned_by_size.items()},
            "growth_ratio": round(self.growth_ratio, 4),
            "memory_bounded_ok": self.bounded_ok,
        }
