"""Shift handover orchestration: persistent per-tray alarms, traceable closure
account (销案账), idempotent staged returns, coverage/process routing, and
memory-bounded alarm queries.

The service is a thin domain layer over :class:`SilkCkptStore`; all multi-row
return/closure/routing/admission transitions are committed by the store in a
single ``BEGIN IMMEDIATE`` transaction so a retry can never partially close a
case.
"""

from __future__ import annotations

import json
import time
import tracemalloc
from dataclasses import replace
from typing import Any, Iterator, Sequence

from ..airflow_step_acc.service import AirflowStepAccService
from ..moisture_curve_norm.service import MoistureCurveNormService
from ..oven_zone_reduce.service import OvenZoneReduceService
from ..scorch_drift_guard.contracts import ScorchGuardPolicy, TrayGuardDecision
from ..silk_ckpt_store.contracts import (
    AdmissionSpec,
    ClosureEventSpec,
    ReturnApplyPlan,
    ReturnRowSpec,
    ShiftHandoverRow,
)
from ..silk_ckpt_store.service import SilkCkptStore
from ..tray_lot_ingest.contracts import IngestWindowPolicy, TraySample
from ..tray_lot_ingest.service import TrayLotIngestService
from .contracts import (
    ACTION_CLOSE_QUALIFIED,
    ACTION_CLOSE_REJECTED,
    ACTION_HOLD_INVALID_PROCESS,
    ACTION_REAFFIRM,
    ACTION_TRANSFER_REBAKE,
    ACTION_UNRELATED,
    CASE_CLOSED_QUALIFIED,
    CASE_CLOSED_REJECTED,
    CASE_OPEN,
    HANDOVER_COMPLETED_REBAKE,
    HANDOVER_COMPLETED_REUSE,
    HANDOVER_RECTIFYING,
    ROUTING_CREATE_REBAKE,
    ROUTING_PENDING,
    ROUTING_REUSE_ORIGINAL,
    VERDICT_QUALIFIED,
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


class ShiftHandoverError(ValueError):
    """Base class for shift-handover domain validation errors."""


class ShiftHandoverConflict(ShiftHandoverError):
    """Raised when an idempotency key collides with a different payload."""


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on", "是", "需要")


class ShiftHandoverService:
    """Owns the shift handover -> alarm cases -> closure ledger workflow."""

    def __init__(
        self,
        store: SilkCkptStore,
        policy: ScorchGuardPolicy | None = None,
        reduce_service: OvenZoneReduceService | None = None,
        acc_service: AirflowStepAccService | None = None,
        ingest_service: TrayLotIngestService | None = None,
        norm_service: MoistureCurveNormService | None = None,
        reduce_config: Any | None = None,
        step_config: Any | None = None,
        norm_config: Any | None = None,
    ) -> None:
        self.store = store
        self.policy = policy or ScorchGuardPolicy()
        self.policy.validate()
        self._reduce = reduce_service or OvenZoneReduceService()
        self._acc = acc_service or AirflowStepAccService()
        self._ingest = ingest_service or TrayLotIngestService()
        self._norm = norm_service or MoistureCurveNormService()
        self._reduce_config = reduce_config
        self._step_config = step_config
        self._norm_config = norm_config

    # ------------------------------------------------------------------
    # Opening a shift handover with complete per-tray evidence
    # ------------------------------------------------------------------

    def open_from_halt(
        self,
        *,
        batch_key: str,
        cutoff_ts: int,
        report: Any,
        profile_by_key: dict[tuple[str, int, int], int] | None = None,
        operator: str | None = None,
        shift_key: str | None = None,
        handover_id: str | None = None,
        lot_id: str = "",
        note: str = "",
    ) -> dict[str, Any]:
        """Persist a whole-batch scorch rejection as a handover + every alarm.

        Called by the pipeline on ``ScorchGuardReport.batch_halted`` so the
        422 path no longer loses per-tray evidence.  Idempotent for the same
        ``batch_key``/alarm digest (a retried rejection opens nothing twice).
        """
        profile_map = profile_by_key or {}
        alarms: list[dict[str, Any]] = []
        for dec in report.decisions:
            if dec.action not in ("quarantine", "reject_stale_profile"):
                continue
            origin_rev = profile_map.get((dec.lot_id, dec.tier_id, dec.tray_index), self.policy.expected_profile_rev)
            alarms.append(self._alarm_dict_from_decision(dec, origin_rev))
        resolved_id = handover_id or f"HO-{batch_key}"
        return self._open_handover_core(
            handover_id=resolved_id,
            shift_key=shift_key or batch_key,
            source_batch_key=batch_key,
            lot_id=lot_id or self._first_lot(alarms),
            operator=operator or "",
            note=note or "whole-batch scorch/profile rejection; per-tray alarms preserved",
            governing_profile_rev=self.policy.expected_profile_rev,
            expected_profile_rev=self.policy.expected_profile_rev,
            cutoff_ts=int(cutoff_ts),
            alarms=alarms,
        )

    def open_handover(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Open a shift handover from an explicit 交班入口 request body."""
        if not isinstance(payload, dict):
            raise ShiftHandoverError("handover payload must be an object")
        handover_id = str(payload.get("handover_id") or payload.get("shift_id") or "").strip()
        source_batch_key = str(
            payload.get("source_batch_key") or payload.get("batch_key") or payload.get("rejected_batch_key") or ""
        ).strip()
        if not handover_id:
            raise ShiftHandoverError("missing handover_id")
        if not source_batch_key:
            raise ShiftHandoverError("missing source_batch_key")
        raw_alarms = payload.get("alarms")
        if raw_alarms is None:
            raw_alarms = payload.get("cases") or payload.get("tray_alarms") or []
        if not isinstance(raw_alarms, list):
            raise ShiftHandoverError("alarms must be a list")
        governing = int(payload.get("governing_profile_rev", self.policy.expected_profile_rev))
        expected = int(payload.get("expected_profile_rev", self.policy.expected_profile_rev))
        alarms = [self._normalize_alarm_input(item, governing) for item in raw_alarms]
        return self._open_handover_core(
            handover_id=handover_id,
            shift_key=str(payload.get("shift_key") or handover_id),
            source_batch_key=source_batch_key,
            lot_id=str(payload.get("lot_id") or self._first_lot(alarms)),
            operator=str(payload.get("operator") or payload.get("handover_operator") or ""),
            note=str(payload.get("note") or ""),
            governing_profile_rev=governing,
            expected_profile_rev=expected,
            cutoff_ts=int(payload.get("cutoff_ts", 3600)),
            alarms=alarms,
        )

    def _open_handover_core(self, *, handover_id: str, shift_key: str, source_batch_key: str,
                            lot_id: str, operator: str, note: str, governing_profile_rev: int,
                            expected_profile_rev: int, cutoff_ts: int,
                            alarms: Sequence[dict[str, Any]]) -> dict[str, Any]:
        digest = canonical_json_digest({
            "handover_id": handover_id,
            "source_batch_key": source_batch_key,
            "alarms": [self._alarm_digest_view(a) for a in alarms],
        })
        result = self.store.open_shift_handover(
            handover_id=handover_id, shift_key=shift_key, source_batch_key=source_batch_key,
            lot_id=lot_id, operator=operator, note=note,
            governing_profile_rev=governing_profile_rev,
            expected_profile_rev=expected_profile_rev, cutoff_ts=cutoff_ts,
            payload_digest=digest, alarms=alarms,
        )
        if result.status == "conflict":
            raise ShiftHandoverConflict(result.message)
        record = HandoverRecord.from_row(result.handover) if result.handover is not None else None
        return {
            "status": result.status,
            "replayed": result.status == "idempotent_replay",
            "message": result.message,
            "handover": record.to_dict() if record is not None else None,
            "handover_id": handover_id,
            "alarm_count": len(result.cases),
            "alarms": [AlarmCase.from_row(c).to_dict() for c in result.cases],
        }

    @staticmethod
    def _alarm_dict_from_decision(dec: TrayGuardDecision, origin_profile_rev: int) -> dict[str, Any]:
        alarm_kind = "stale_profile" if dec.action == "reject_stale_profile" else "scorch"
        return {
            "lot_id": dec.lot_id, "tier_id": dec.tier_id, "tray_index": dec.tray_index,
            "tray_key": build_tray_key(dec.lot_id, dec.tier_id, dec.tray_index),
            "alarm_kind": alarm_kind, "reason": dec.reason,
            "risk_score": float(dec.risk_score), "origin_profile_rev": int(origin_profile_rev),
        }

    @staticmethod
    def _normalize_alarm_input(item: Any, default_profile: int) -> dict[str, Any]:
        if not isinstance(item, dict):
            raise ShiftHandoverError("each alarm must be an object")
        try:
            lot_id = str(item["lot_id"])
            tier_id = int(item["tier_id"])
            tray_index = int(item["tray_index"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ShiftHandoverError(f"alarm missing lot_id/tier_id/tray_index: {item!r}") from exc
        return {
            "lot_id": lot_id,
            "tier_id": tier_id,
            "tray_index": tray_index,
            "tray_key": str(item.get("tray_key") or build_tray_key(lot_id, tier_id, tray_index)),
            "alarm_kind": str(item.get("alarm_kind") or (
                "stale_profile" if "profile" in str(item.get("reason", "")) else "scorch")),
            "reason": str(item.get("reason") or item.get("alarm_reason") or "manual_alarm"),
            "risk_score": float(item.get("risk_score", 0.0) or 0.0),
            "origin_profile_rev": int(item.get("profile_rev", item.get("origin_profile_rev", default_profile))),
        }

    @staticmethod
    def _alarm_digest_view(alarm: dict[str, Any]) -> dict[str, Any]:
        return {
            "tray_key": alarm["tray_key"], "alarm_kind": alarm["alarm_kind"],
            "reason": alarm["reason"], "risk_score": round(float(alarm["risk_score"]), 6),
            "origin_profile_rev": int(alarm["origin_profile_rev"]),
        }

    @staticmethod
    def _first_lot(alarms: Sequence[dict[str, Any]]) -> str:
        return str(alarms[0]["lot_id"]) if alarms else ""

    # ------------------------------------------------------------------
    # Staged rectification returns (分批回传) with retry idempotency
    # ------------------------------------------------------------------

    def submit_return(self, payload: dict[str, Any]) -> ReturnReceipt:
        """Apply one batch of rectification review results.

        The ``return_id`` is the idempotency key: a retry with the same payload
        returns the original receipt and appends no closure rows.  Same
        ``return_id`` with a different digest is a conflict.
        """
        if not isinstance(payload, dict):
            raise ShiftHandoverError("return payload must be an object")
        return_id = str(payload.get("return_id") or payload.get("return_key") or payload.get("id") or "").strip()
        if not return_id:
            raise ShiftHandoverError("missing return_id (idempotency key for the staged return)")
        ref = (
            payload.get("handover_id") or payload.get("shift_key")
            or payload.get("source_batch_key") or payload.get("batch_key")
        )
        handover = self.store.find_shift_handover_ref(str(ref or ""))
        if handover is None:
            return self._not_found_receipt(return_id, str(ref or ""))

        digest = self._digest_return_payload(payload, handover.handover_id)
        existing = self.store.get_rectification_return(return_id)
        if existing is not None:
            if existing.payload_digest == digest:
                return self._replay_receipt(existing, handover)
            return self._conflict_receipt(return_id, handover, existing)

        raw_items = payload.get("items")
        if raw_items is None:
            raw_items = payload.get("trays") or payload.get("reviews") or []
        if not isinstance(raw_items, list):
            raise ShiftHandoverError("return items must be a list")

        now = time.time()
        return_profile = int(payload.get(
            "profile_rev", payload.get("review_profile_rev", self.policy.expected_profile_rev)))
        reviewer = str(payload.get("reviewer") or payload.get("operator") or handover.operator or "")
        seq = int(payload.get("seq", payload.get("sequence", handover.return_count + 1)))
        rebake_batch_key = str(payload.get("rebake_batch_key") or payload.get("rebake_key") or "")
        requested_child_id = str(payload.get("rebake_handover_id") or "")
        rebake_requested = (
            _truthy(payload.get("rebake"))
            or _truthy(payload.get("is_rebake"))
            or str(payload.get("record_mode") or payload.get("routing_hint") or "").strip()
            == ROUTING_CREATE_REBAKE
            or bool(rebake_batch_key.strip())
            or bool(requested_child_id.strip())
        )

        events: list[ClosureEventSpec] = []
        outcomes: list[ReturnItemOutcome] = []
        q_count = r_count = inv_count = unknown_count = reaffirmed_count = 0
        open_delta = q_delta = rejected_delta = invalid_delta = 0

        for item_seq, raw_item in enumerate(raw_items):
            outcome, event = self._process_return_item(
                raw_item=raw_item, item_seq=item_seq, return_id=return_id,
                handover=handover, return_profile=return_profile, reviewer=reviewer, now=now,
            )
            outcomes.append(outcome)
            if event is not None:
                events.append(event)
            if outcome.action == ACTION_CLOSE_QUALIFIED:
                q_count += 1; q_delta += 1; open_delta -= 1
            elif outcome.action == ACTION_CLOSE_REJECTED:
                r_count += 1; rejected_delta += 1; open_delta -= 1
            elif outcome.action == ACTION_HOLD_INVALID_PROCESS:
                inv_count += 1; invalid_delta += 1
            elif outcome.action == ACTION_REAFFIRM:
                reaffirmed_count += 1
            elif outcome.action == ACTION_UNRELATED:
                unknown_count += 1

        projected_open = max(0, handover.open_count + open_delta)
        already_finalized = handover.status in (HANDOVER_COMPLETED_REUSE, HANDOVER_COMPLETED_REBAKE)
        completing = (
            not already_finalized and handover.alarm_total > 0 and projected_open == 0
        )

        routing = self._evaluate_routing(
            handover=handover, events=events, completing=completing,
            rebake_requested=rebake_requested, projected_open=projected_open,
        )

        admission_spec: AdmissionSpec | None = None
        rebake_spec = None
        transfer_events: list[ClosureEventSpec] = []
        legacy_hold_ids: tuple[int, ...] = ()
        child_id = ""
        patch_status: str | None = None
        patch_decision: str | None = None
        patch_routed: str | None = None
        patch_master_key: str | None = None
        finalized_at: float | None = None

        if completing:
            finalized_at = now
            close_profile_changed = self._process_changed(handover, events)
            if routing.mode == ROUTING_CREATE_REBAKE:
                child_id = requested_child_id or f"{handover.handover_id}#REBAKE"
                child_exists = self.store.get_shift_handover(child_id) is not None
                rebake_key = rebake_batch_key or f"{handover.source_batch_key}__rebake"
                admission_spec = self._build_admission(
                    handover=handover, events=events, payload=payload,
                    batch_key=rebake_key, now=now,
                )
                if child_exists:
                    patch_routed = child_id
                else:
                    rebake_spec = self._build_rebake_spec(
                        child_id=child_id, rebake_key=rebake_key, handover=handover,
                        qualified_total=handover.closed_qualified_count + q_delta,
                        reviewer=reviewer, payload_digest=digest, now=now,
                        note=str(payload.get("rebake_note") or ""),
                    )
                    patch_routed = child_id
                transfer_events, _transfer_hold_ids = self._build_transfer_events(
                    handover=handover, return_id=f"ROUTE:{handover.handover_id}",
                    child_id=child_id, reviewer=reviewer, now=now,
                )
                legacy_hold_ids = self._plan_legacy_hold_ids(handover, events)
                patch_status = HANDOVER_COMPLETED_REBAKE
                patch_decision = ROUTING_CREATE_REBAKE
                patch_master_key = rebake_key
            else:
                master_key = str(
                    payload.get("master_batch_key") or payload.get("admission_batch_key")
                    or payload.get("ledger_batch_key") or f"{handover.source_batch_key}__rectify"
                )
                admission_spec = self._build_admission(
                    handover=handover, events=events, payload=payload,
                    batch_key=master_key, now=now,
                )
                legacy_hold_ids = self._plan_legacy_hold_ids(handover, events)
                patch_status = HANDOVER_COMPLETED_REUSE
                patch_decision = ROUTING_REUSE_ORIGINAL
                patch_routed = ""
                patch_master_key = master_key
        elif not already_finalized:
            patch_status = HANDOVER_RECTIFYING if (q_count or r_count or inv_count or events) else handover.status
            patch_decision = ROUTING_PENDING
            patch_routed = handover.routed_handover_id or None

        return_row = ReturnRowSpec(
            return_id=return_id, handover_id=handover.handover_id,
            rebake_handover_id=child_id if completing and routing.mode == ROUTING_CREATE_REBAKE else "",
            seq=seq, profile_rev=return_profile,
            process_valid=(inv_count == 0),
            reviewer=reviewer, item_count=len(raw_items),
            qualified_count=q_count, rejected_count=r_count, invalid_count=inv_count,
            payload_digest=digest, status="applied",
            coverage_complete=bool(completing), routing_decision=routing.mode, created_at=now,
        )
        patch = self._build_patch(
            handover_id=handover.handover_id, open_delta=open_delta,
            qualified_delta=q_delta, rejected_delta=rejected_delta,
            invalid_delta=invalid_delta,
            return_delta=1, updated_at=now, status=patch_status,
            coverage_complete=bool(completing), routing_decision=patch_decision,
            routed_handover_id=patch_routed, master_batch_key=patch_master_key,
            finalized_at=finalized_at,
        )
        plan = ReturnApplyPlan(
            return_row=return_row, closure_events=tuple(events), handover_patch=patch,
            admission=admission_spec, rebake_handover=rebake_spec,
            transfer_events=tuple(transfer_events), close_legacy_hold_ids=legacy_hold_ids,
            legacy_closed_at=now if legacy_hold_ids else None,
        )
        apply_result = self.store.apply_return_plan(plan)
        if apply_result.status == "conflict_revision":
            return ReturnReceipt(
                status="conflict", return_id=return_id, handover_id=handover.handover_id,
                applied=False, replayed=False, item_count=len(raw_items),
                qualified_count=q_count, rejected_count=r_count, invalid_count=inv_count,
                unknown_count=unknown_count, reaffirmed_count=reaffirmed_count,
                appended_closures=0, alarm_total=handover.alarm_total,
                open_alarm_count=handover.open_count, coverage_complete=False,
                routing=routing, handover_status=handover.status,
                handover=HandoverRecord.from_row(handover), master_ledger=None,
                rebake_handover_id=None, items=tuple(outcomes), message=apply_result.message,
            )
        if apply_result.status == "duplicate":
            fresh_return = self.store.get_rectification_return(return_id)
            fresh_handover = self.store.get_shift_handover(handover.handover_id) or handover
            if fresh_return is not None:
                return self._replay_receipt(fresh_return, fresh_handover)

        fresh_handover = apply_result.handover or self.store.get_shift_handover(handover.handover_id)
        assert fresh_handover is not None
        master_ledger = None
        if apply_result.admission_revision is not None and admission_spec is not None:
            master_ledger = {
                "status": "committed",
                "batch_key": admission_spec.batch_key,
                "revision": apply_result.admission_revision,
                "active_count": admission_spec.active_count,
                "payload_digest": admission_spec.payload_digest,
                "exact_digest": admission_spec.exact_digest,
                "admitted_trays": admission_spec.active_count,
            }
        receipt_routing = self._routing_from_handover(fresh_handover, routing)
        return ReturnReceipt(
            status="applied", return_id=return_id, handover_id=handover.handover_id,
            applied=True, replayed=False, item_count=len(raw_items),
            qualified_count=q_count, rejected_count=r_count, invalid_count=inv_count,
            unknown_count=unknown_count, reaffirmed_count=reaffirmed_count,
            appended_closures=len(events) + len(transfer_events),
            alarm_total=fresh_handover.alarm_total,
            open_alarm_count=fresh_handover.open_count,
            coverage_complete=bool(fresh_handover.coverage_complete),
            routing=receipt_routing, handover_status=fresh_handover.status,
            handover=HandoverRecord.from_row(fresh_handover),
            master_ledger=master_ledger,
            rebake_handover_id=(fresh_handover.routed_handover_id or child_id or None),
            items=tuple(outcomes),
            message="return applied; closure ledger appended atomically",
        )

    def _process_return_item(
        self, *, raw_item: Any, item_seq: int, return_id: str,
        handover: ShiftHandoverRow, return_profile: int, reviewer: str, now: float,
    ) -> tuple[ReturnItemOutcome, ClosureEventSpec | None]:
        if not isinstance(raw_item, dict):
            raise ShiftHandoverError(f"return item #{item_seq} must be an object")
        try:
            lot_id = str(raw_item["lot_id"])
            tier_id = int(raw_item["tier_id"])
            tray_index = int(raw_item["tray_index"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ShiftHandoverError(
                f"return item #{item_seq} missing lot_id/tier_id/tray_index"
            ) from exc
        tray_key = str(raw_item.get("tray_key") or build_tray_key(lot_id, tier_id, tray_index))
        verdict_raw = (
            raw_item.get("verdict", raw_item.get("result", raw_item.get("disposition",
            raw_item.get("conclusion", raw_item.get("review_result")))))
        )
        verdict = normalize_verdict(verdict_raw)
        item_profile = int(raw_item.get("profile_rev", raw_item.get("review_profile_rev", return_profile)))
        process_valid = item_profile == self.policy.expected_profile_rev
        case = self.store.get_alarm_case_by_key(handover.handover_id, tray_key)

        base_outcome = ReturnItemOutcome(
            tray_key=tray_key, lot_id=lot_id, tier_id=tier_id, tray_index=tray_index,
            verdict=verdict, profile_rev=item_profile, process_valid=process_valid,
            case_id=case.case_id if case else None, action="", before_status="",
            after_status="",
        )
        detail_json = json.dumps(
            {"item": raw_item, "verdict": verdict, "reviewer": reviewer},
            sort_keys=True, ensure_ascii=False, default=str,
        )
        digest = canonical_json_digest({"return_id": return_id, "tray_key": tray_key,
                                       "verdict": verdict, "profile_rev": item_profile})

        if case is None:
            outcome = replace(
                base_outcome, action=ACTION_UNRELATED, before_status="", after_status="",
                note="tray has no open alarm case in this handover",
            )
            return outcome, None

        if case.status != CASE_OPEN:
            event = ClosureEventSpec(
                return_id=return_id, tray_key=tray_key, item_seq=item_seq, verdict=verdict,
                review_profile_rev=item_profile, process_valid=process_valid,
                action=ACTION_REAFFIRM, before_status=case.status, after_status=case.status,
                closure_kind="review", reviewer=reviewer, detail_json=detail_json,
                payload_digest=digest, case_id=case.case_id, update_case=False,
            )
            outcome = replace(
                base_outcome, action=ACTION_REAFFIRM,
                before_status=case.status, after_status=case.status,
                note="case already closed; review reaffirmed in ledger",
            )
            return outcome, event

        if not process_valid:
            event = ClosureEventSpec(
                return_id=return_id, tray_key=tray_key, item_seq=item_seq, verdict=verdict,
                review_profile_rev=item_profile, process_valid=False,
                action=ACTION_HOLD_INVALID_PROCESS, before_status=CASE_OPEN, after_status=CASE_OPEN,
                closure_kind="review", reviewer=reviewer, detail_json=detail_json,
                payload_digest=digest, case_id=case.case_id, update_case=False,
            )
            outcome = replace(
                base_outcome, action=ACTION_HOLD_INVALID_PROCESS,
                before_status=CASE_OPEN, after_status=CASE_OPEN,
                note=f"old/invalid process profile_rev={item_profile} != "
                     f"current={self.policy.expected_profile_rev}; alarm stays open",
            )
            return outcome, event

        if verdict == VERDICT_QUALIFIED:
            event = ClosureEventSpec(
                return_id=return_id, tray_key=tray_key, item_seq=item_seq, verdict=verdict,
                review_profile_rev=item_profile, process_valid=True,
                action=ACTION_CLOSE_QUALIFIED, before_status=CASE_OPEN,
                after_status=CASE_CLOSED_QUALIFIED, closure_kind="review",
                reviewer=reviewer, detail_json=detail_json, payload_digest=digest,
                case_id=case.case_id, update_case=True, closed_at=now,
            )
            outcome = replace(
                base_outcome, action=ACTION_CLOSE_QUALIFIED,
                before_status=CASE_OPEN, after_status=CASE_CLOSED_QUALIFIED,
                note="qualified review under valid process; alarm closed",
            )
            return outcome, event

        event = ClosureEventSpec(
            return_id=return_id, tray_key=tray_key, item_seq=item_seq, verdict=verdict,
            review_profile_rev=item_profile, process_valid=True,
            action=ACTION_CLOSE_REJECTED, before_status=CASE_OPEN,
            after_status=CASE_CLOSED_REJECTED, closure_kind="review",
            reviewer=reviewer, detail_json=detail_json, payload_digest=digest,
            case_id=case.case_id, update_case=True, closed_at=now,
        )
        outcome = replace(
            base_outcome, action=ACTION_CLOSE_REJECTED,
            before_status=CASE_OPEN, after_status=CASE_CLOSED_REJECTED,
            note="re-review confirms rejection; case dispositioned without master admission",
        )
        return outcome, event

    def _digest_return_payload(self, payload: dict[str, Any], handover_id: str) -> str:
        normalized = {
            "handover_id": handover_id,
            "return_id": str(payload.get("return_id") or payload.get("return_key") or payload.get("id")),
            "profile_rev": payload.get("profile_rev", payload.get("review_profile_rev")),
            "reviewer": payload.get("reviewer") or payload.get("operator"),
            "seq": payload.get("seq", payload.get("sequence")),
            "rebake": payload.get("rebake", payload.get("is_rebake")),
            "rebake_batch_key": payload.get("rebake_batch_key") or payload.get("rebake_key"),
            "rebake_handover_id": payload.get("rebake_handover_id"),
            "record_mode": payload.get("record_mode"),
            "master_batch_key": payload.get("master_batch_key") or payload.get("admission_batch_key"),
            "items": [self._digest_item(item) for item in (
                payload.get("items") if isinstance(payload.get("items"), list)
                else payload.get("trays") if isinstance(payload.get("trays"), list)
                else payload.get("reviews") or []
            )],
        }
        return canonical_json_digest(normalized)

    @staticmethod
    def _digest_item(item: Any) -> Any:
        if not isinstance(item, dict):
            return item
        keep = {
            k: item[k] for k in (
                "lot_id", "tier_id", "tray_index", "tray_key", "verdict", "result",
                "disposition", "conclusion", "review_result", "profile_rev",
                "review_profile_rev", "stage_ts", "wet_bulb_c", "mass_loss_g",
                "airflow_mps", "weight_kg",
            ) if k in item
        }
        return keep

    # ------------------------------------------------------------------
    # Routing + master-ledger admission
    # ------------------------------------------------------------------

    def _evaluate_routing(
        self, *, handover: ShiftHandoverRow, events: Sequence[ClosureEventSpec],
        completing: bool, rebake_requested: bool, projected_open: int,
    ) -> RoutingDecision:
        if not completing:
            return decide_routing(
                coverage_complete=False, process_valid=True, same_process=True,
                rebake_requested=rebake_requested, open_count=projected_open,
                alarm_total=handover.alarm_total,
            )
        changed = self._process_changed(handover, events)
        return decide_routing(
            coverage_complete=True, process_valid=True, same_process=not changed,
            rebake_requested=rebake_requested, open_count=0, alarm_total=handover.alarm_total,
        )

    def _process_changed(self, handover: ShiftHandoverRow, new_events: Sequence[ClosureEventSpec]) -> bool:
        """True when any closing review used a profile != the handover's governing one."""
        profiles: set[int] = set()
        for entry in self.store.list_closure_entries_for_handover(handover.handover_id):
            if entry.action in (ACTION_CLOSE_QUALIFIED, ACTION_CLOSE_REJECTED):
                profiles.add(int(entry.review_profile_rev))
        for ev in new_events:
            if ev.action in (ACTION_CLOSE_QUALIFIED, ACTION_CLOSE_REJECTED):
                profiles.add(int(ev.review_profile_rev))
        return any(rev != handover.governing_profile_rev for rev in profiles)

    def _build_patch(self, **kwargs: Any):
        from ..silk_ckpt_store.contracts import HandoverPatchSpec

        return HandoverPatchSpec(**kwargs)

    def _build_rebake_spec(self, *, child_id: str, rebake_key: str, handover: ShiftHandoverRow,
                           qualified_total: int, reviewer: str, payload_digest: str,
                           now: float, note: str):
        from ..silk_ckpt_store.contracts import RebakeHandoverSpec

        return RebakeHandoverSpec(
            handover_id=child_id, shift_key=child_id, source_batch_key=rebake_key,
            lot_id=handover.lot_id, operator=reviewer or handover.operator,
            note=note or f"System-created re-bake record linked to {handover.handover_id}",
            governing_profile_rev=self.policy.expected_profile_rev,
            expected_profile_rev=self.policy.expected_profile_rev,
            cutoff_ts=handover.cutoff_ts, payload_digest=payload_digest,
            created_at=now, qualified_count=max(0, qualified_total),
        )

    def _build_transfer_events(
        self, *, handover: ShiftHandoverRow, return_id: str, child_id: str,
        reviewer: str, now: float,
    ) -> tuple[tuple[ClosureEventSpec, ...], tuple[int, ...]]:
        cases = self.store.list_alarm_cases_for_handover(handover.handover_id)
        events: list[ClosureEventSpec] = []
        hold_ids: list[int] = []
        detail = json.dumps({"rebake_handover_id": child_id, "route": ROUTING_CREATE_REBAKE},
                            sort_keys=True)
        for seq, case in enumerate(cases):
            events.append(ClosureEventSpec(
                return_id=return_id, tray_key=case.tray_key, item_seq=seq,
                verdict="transferred", review_profile_rev=self.policy.expected_profile_rev,
                process_valid=True, action=ACTION_TRANSFER_REBAKE,
                before_status=case.status, after_status=case.status,
                closure_kind="transfer_rebake", reviewer=reviewer, detail_json=detail,
                payload_digest=canonical_json_digest(
                    {"route": return_id, "tray_key": case.tray_key, "child": child_id}),
                case_id=case.case_id, update_case=False,
            ))
            if case.legacy_hold_id is not None and case.status != CASE_OPEN:
                hold_ids.append(case.legacy_hold_id)
        return tuple(events), tuple(hold_ids)

    def _closed_legacy_hold_ids(self, handover: ShiftHandoverRow) -> tuple[int, ...]:
        return tuple(
            c.legacy_hold_id for c in self.store.list_alarm_cases_for_handover(handover.handover_id)
            if c.legacy_hold_id is not None and c.status != CASE_OPEN
        )

    def _plan_legacy_hold_ids(
        self, handover: ShiftHandoverRow, new_events: Sequence[ClosureEventSpec],
    ) -> tuple[int, ...]:
        """Legacy scorch-hold ids closed by already-persisted or planned transitions."""
        cases_by_id = {
            case.case_id: case
            for case in self.store.list_alarm_cases_for_handover(handover.handover_id)
        }
        ids: set[int] = set()
        for case in cases_by_id.values():
            if case.status != CASE_OPEN and case.legacy_hold_id is not None:
                ids.add(case.legacy_hold_id)
        for ev in new_events:
            if ev.update_case and ev.case_id:
                case = cases_by_id.get(ev.case_id)
                if case is not None and case.legacy_hold_id is not None:
                    ids.add(case.legacy_hold_id)
        return tuple(sorted(ids))

    def _build_admission(
        self, *, handover: ShiftHandoverRow, events: Sequence[ClosureEventSpec],
        payload: dict[str, Any], batch_key: str, now: float,
    ) -> AdmissionSpec:
        """Reduce the qualified reviewed trays and prepare a master-ledger commit."""
        samples = self._collect_admission_samples(handover, events, payload)
        if not samples:
            # Defensive fallback: every qualified case still maps to a tray identity.
            qualified_cases = [
                c for c in self.store.list_alarm_cases_for_handover(handover.handover_id)
                if c.status == CASE_CLOSED_QUALIFIED
            ]
            samples = [
                TraySample(
                    lot_id=c.lot_id, tier_id=c.tier_id, tray_index=c.tray_index,
                    stage_ts=handover.cutoff_ts or 3600, wet_bulb_c=62.0 + c.tier_id * 0.7,
                    mass_loss_g=18.0 + c.tier_id * 0.5, airflow_mps=1.85 - c.tier_id * 0.04,
                    weight_kg=4.0, profile_rev=self.policy.expected_profile_rev,
                )
                for c in qualified_cases
            ]
        cutoff = int(payload.get("cutoff_ts", handover.cutoff_ts or 3600))
        ingested = self._ingest.ingest(
            samples, IngestWindowPolicy(cutoff_ts=cutoff), batch_key=batch_key,
        )
        normalized, _profiles = self._norm.normalize_batch(
            ingested.active_samples, config=self._norm_config,
        )
        zmap = self._reduce.summarize_partition(normalized, config=self._reduce_config)
        reduction = self._reduce.finalize(zmap)
        reduction_json = self._reduce.serialize_zone_map(zmap)
        head = self.store.get_head_state()
        acc_receipt = self._acc.apply_micro_batches(
            head, [reduction], head.revision, config=self._step_config,
        )
        candidate_state = acc_receipt.state if acc_receipt.accepted else head
        payload_digest = canonical_json_digest([s.to_dict() for s in ingested.active_samples])
        return AdmissionSpec(
            batch_key=batch_key, expected_revision=head.revision,
            weight_state=candidate_state, active_count=reduction.total_active,
            payload_digest=payload_digest, exact_digest=reduction.exact_digest,
            reduction_json=reduction_json,
        )

    def _collect_admission_samples(
        self, handover: ShiftHandoverRow, new_events: Sequence[ClosureEventSpec],
        payload: dict[str, Any],
    ) -> list[TraySample]:
        explicit = payload.get("samples") or payload.get("admit_samples") or payload.get("admission_samples")
        if isinstance(explicit, list) and explicit:
            return [self._sample_from_item(item, self.policy.expected_profile_rev, handover.cutoff_ts)
                    for item in explicit if isinstance(item, dict)]
        items: list[dict[str, Any]] = []
        for entry in self.store.list_closure_entries_for_handover(handover.handover_id):
            if entry.action != ACTION_CLOSE_QUALIFIED:
                continue
            try:
                detail = json.loads(entry.detail_json)
            except (TypeError, ValueError):
                detail = {}
            item = detail.get("item") if isinstance(detail, dict) else None
            if isinstance(item, dict):
                items.append(item)
        for ev in new_events:
            if ev.action != ACTION_CLOSE_QUALIFIED:
                continue
            try:
                detail = json.loads(ev.detail_json)
            except (TypeError, ValueError):
                detail = {}
            item = detail.get("item") if isinstance(detail, dict) else None
            if isinstance(item, dict):
                items.append(item)
        return [
            self._sample_from_item(item, self.policy.expected_profile_rev, handover.cutoff_ts)
            for item in items
        ]

    @staticmethod
    def _sample_from_item(item: dict[str, Any], fallback_profile: int, cutoff_ts: int) -> TraySample:
        """Build a TraySample from a review item, synthesising neutral metrics if absent."""
        tier_id = int(item["tier_id"])
        tray_index = int(item["tray_index"])
        lot_id = str(item["lot_id"])
        has_metrics = all(key in item for key in ("stage_ts", "wet_bulb_c", "mass_loss_g", "airflow_mps"))
        if has_metrics:
            return TraySample.from_dict({
                "lot_id": lot_id, "tier_id": tier_id, "tray_index": tray_index,
                "stage_ts": int(item["stage_ts"]), "wet_bulb_c": float(item["wet_bulb_c"]),
                "mass_loss_g": float(item["mass_loss_g"]), "airflow_mps": float(item["airflow_mps"]),
                "weight_kg": float(item.get("weight_kg", 4.0)),
                "is_padding": bool(item.get("is_padding", False)),
                "sensor_ok": bool(item.get("sensor_ok", True)),
                "profile_rev": int(item.get("profile_rev", fallback_profile)),
            })
        return TraySample(
            lot_id=lot_id, tier_id=tier_id, tray_index=tray_index,
            stage_ts=int(item.get("stage_ts", cutoff_ts or 3600)),
            wet_bulb_c=float(item.get("wet_bulb_c", round(62.0 + tier_id * 0.7, 3))),
            mass_loss_g=float(item.get("mass_loss_g", round(18.0 + tier_id * 0.5, 3))),
            airflow_mps=float(item.get("airflow_mps", round(1.85 - tier_id * 0.04, 3))),
            weight_kg=float(item.get("weight_kg", 4.0)),
            profile_rev=int(item.get("profile_rev", item.get("review_profile_rev", fallback_profile))),
        )

    def _routing_from_handover(self, handover: ShiftHandoverRow,
                               fallback: RoutingDecision) -> RoutingDecision:
        mode = handover.routing_decision
        if mode == ROUTING_PENDING:
            return RoutingDecision(
                mode=ROUTING_PENDING, coverage_complete=bool(handover.coverage_complete),
                process_valid=handover.invalid_process_count == 0 or handover.open_count == 0,
                same_process=True, rebake_requested=False,
                open_count=handover.open_count, alarm_total=handover.alarm_total,
                reason=fallback.reason,
            )
        return RoutingDecision(
            mode=mode, coverage_complete=True, process_valid=True,
            same_process=(mode == ROUTING_REUSE_ORIGINAL),
            rebake_requested=(mode == ROUTING_CREATE_REBAKE),
            open_count=0, alarm_total=handover.alarm_total,
            reason=fallback.reason if fallback.mode == mode else f"settled as {mode}",
        )

    # ------------------------------------------------------------------
    # Replay / not-found / conflict receipts
    # ------------------------------------------------------------------

    def _not_found_receipt(self, return_id: str, ref: str) -> ReturnReceipt:
        routing = decide_routing(coverage_complete=False, process_valid=False,
                                 same_process=True, rebake_requested=False)
        return ReturnReceipt(
            status="handover_not_found", return_id=return_id, handover_id=ref,
            applied=False, replayed=False, item_count=0, qualified_count=0,
            rejected_count=0, invalid_count=0, unknown_count=0, reaffirmed_count=0,
            appended_closures=0, alarm_total=0, open_alarm_count=0, coverage_complete=False,
            routing=routing, handover_status="", handover=None, master_ledger=None,
            rebake_handover_id=None, items=(),
            message=f"no shift handover matches handover_id/shift_key/source_batch_key={ref!r}",
        )

    def _conflict_receipt(self, return_id: str, handover: ShiftHandoverRow,
                          existing: Any) -> ReturnReceipt:
        routing = decide_routing(coverage_complete=bool(handover.coverage_complete),
                                 process_valid=True, same_process=True,
                                 rebake_requested=False, open_count=handover.open_count,
                                 alarm_total=handover.alarm_total)
        return ReturnReceipt(
            status="conflict", return_id=return_id, handover_id=handover.handover_id,
            applied=False, replayed=False, item_count=int(existing.item_count),
            qualified_count=int(existing.qualified_count),
            rejected_count=int(existing.rejected_count),
            invalid_count=int(existing.invalid_count), unknown_count=0,
            reaffirmed_count=0, appended_closures=0, alarm_total=handover.alarm_total,
            open_alarm_count=handover.open_count,
            coverage_complete=bool(handover.coverage_complete), routing=routing,
            handover_status=handover.status, handover=HandoverRecord.from_row(handover),
            master_ledger=None, rebake_handover_id=handover.routed_handover_id or None,
            items=(), message="return_id already used with a different payload digest",
        )

    def _replay_receipt(self, existing: Any, handover: ShiftHandoverRow) -> ReturnReceipt:
        fallback = decide_routing(
            coverage_complete=bool(handover.coverage_complete), process_valid=True,
            same_process=(handover.routing_decision != ROUTING_CREATE_REBAKE),
            rebake_requested=(handover.routing_decision == ROUTING_CREATE_REBAKE),
            open_count=handover.open_count, alarm_total=handover.alarm_total,
        )
        routing = self._routing_from_handover(handover, fallback)
        master_ledger = None
        if handover.master_revision:
            master_ledger = {
                "status": "committed", "batch_key": handover.master_batch_key,
                "revision": handover.master_revision,
            }
        return ReturnReceipt(
            status="idempotent_replay", return_id=existing.return_id,
            handover_id=handover.handover_id, applied=False, replayed=True,
            item_count=int(existing.item_count), qualified_count=int(existing.qualified_count),
            rejected_count=int(existing.rejected_count), invalid_count=int(existing.invalid_count),
            unknown_count=0, reaffirmed_count=0, appended_closures=0,
            alarm_total=handover.alarm_total, open_alarm_count=handover.open_count,
            coverage_complete=bool(handover.coverage_complete), routing=routing,
            handover_status=handover.status, handover=HandoverRecord.from_row(handover),
            master_ledger=master_ledger,
            rebake_handover_id=handover.routed_handover_id or None, items=(),
            message="same return_id and payload already applied; no duplicate closure",
        )

    # ------------------------------------------------------------------
    # Queries — keyset paging + streaming so peak memory is history-independent
    # ------------------------------------------------------------------

    def get_handover(self, ref: str) -> HandoverRecord | None:
        row = self.store.find_shift_handover_ref(ref)
        return HandoverRecord.from_row(row) if row is not None else None

    def list_handovers(self, status: str | None = None, limit: int = 100,
                       offset: int = 0) -> PageResult:
        rows = self.store.list_shift_handovers(status=status, limit=limit, offset=offset)
        total = self.store.count_shift_handovers(status=status)
        items = tuple(HandoverRecord.from_row(r) for r in rows)
        page_size = max(1, min(int(limit), 1000))
        return PageResult(items=items, next_cursor=None, has_more=offset + len(items) < total,
                          total=total, limit=page_size, cursor=offset)

    def query_alarms(
        self, *, handover_id: str | None = None, status: str | None = None,
        lot_id: str | None = None, tier_id: int | None = None, tray_index: int | None = None,
        cursor: int = 0, limit: int = 100,
    ) -> PageResult:
        page_size = max(1, min(int(limit), 1000))
        rows, next_cursor = self.store.page_alarm_cases(
            handover_id=handover_id, status=status, lot_id=lot_id, tier_id=tier_id,
            tray_index=tray_index, cursor=int(cursor), limit=page_size,
        )
        total = self.store.count_alarm_cases(
            handover_id=handover_id, status=status, lot_id=lot_id,
            tier_id=tier_id, tray_index=tray_index,
        )
        items = tuple(AlarmCase.from_row(r) for r in rows)
        return PageResult(items=items, next_cursor=next_cursor,
                          has_more=next_cursor is not None, total=total,
                          limit=page_size, cursor=int(cursor))

    def stream_alarm_cases(
        self, *, handover_id: str | None = None, status: str | None = None,
        lot_id: str | None = None, tier_id: int | None = None, tray_index: int | None = None,
        batch_size: int = 500,
    ) -> Iterator[AlarmCase]:
        """Yield every matching alarm via keyset pages without accumulating history."""
        page_size = max(1, min(int(batch_size), 1000))
        cursor = 0
        while True:
            rows, next_cursor = self.store.page_alarm_cases(
                handover_id=handover_id, status=status, lot_id=lot_id, tier_id=tier_id,
                tray_index=tray_index, cursor=cursor, limit=page_size,
            )
            for row in rows:
                yield AlarmCase.from_row(row)
            if next_cursor is None:
                break
            cursor = next_cursor

    # Backwards-friendly alias for callers expecting iter_* naming.
    iter_alarm_cases = stream_alarm_cases

    def query_closures(
        self, *, handover_id: str | None = None, return_id: str | None = None,
        cursor: int = 0, limit: int = 100,
    ) -> PageResult:
        page_size = max(1, min(int(limit), 1000))
        rows, next_cursor = self.store.page_closure_entries(
            handover_id=handover_id, return_id=return_id, cursor=int(cursor), limit=page_size,
        )
        items = tuple(ClosureEntry.from_row(r) for r in rows)
        # Total count for closure ledger via paged-independent COUNT.
        total = self._count_closures(handover_id=handover_id, return_id=return_id)
        return PageResult(items=items, next_cursor=next_cursor,
                          has_more=next_cursor is not None, total=total,
                          limit=page_size, cursor=int(cursor))

    def stream_closure_entries(
        self, *, handover_id: str | None = None, return_id: str | None = None,
        batch_size: int = 500,
    ) -> Iterator[ClosureEntry]:
        page_size = max(1, min(int(batch_size), 1000))
        cursor = 0
        while True:
            rows, next_cursor = self.store.page_closure_entries(
                handover_id=handover_id, return_id=return_id, cursor=cursor, limit=page_size,
            )
            for row in rows:
                yield ClosureEntry.from_row(row)
            if next_cursor is None:
                break
            cursor = next_cursor

    def _count_closures(self, *, handover_id: str | None, return_id: str | None) -> int:
        clauses: list[str] = []
        params: list[Any] = []
        if handover_id:
            clauses.append("handover_id = ?"); params.append(handover_id)
        if return_id:
            clauses.append("return_id = ?"); params.append(return_id)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self.store._lock:  # noqa: SLF001 - same ledger lock
            row = self.store._conn.execute(
                f"SELECT COUNT(*) AS n FROM closure_ledger{where}", params
            ).fetchone()
            return int(row["n"])

    def alarm_summary(self, handover_id: str | None = None) -> dict[str, Any]:
        """O(1)-style COUNT summary; never loads alarm rows into memory."""
        total = self.store.count_alarm_cases(handover_id=handover_id)
        open_count = self.store.count_alarm_cases(handover_id=handover_id, status=CASE_OPEN)
        qualified = self.store.count_alarm_cases(
            handover_id=handover_id, status=CASE_CLOSED_QUALIFIED)
        rejected = self.store.count_alarm_cases(
            handover_id=handover_id, status=CASE_CLOSED_REJECTED)
        return {
            "handover_id": handover_id,
            "total_alarms": total,
            "open_alarms": open_count,
            "closed_qualified": qualified,
            "closed_rejected": rejected,
            "alarm_cleared": total > 0 and open_count == 0,
        }

    # ------------------------------------------------------------------
    # Explicit finalize / memory probe
    # ------------------------------------------------------------------

    def finalize_handover(self, ref: str) -> dict[str, Any]:
        """Re-evaluate and settle a handover without a new return batch.

        Useful for operators closing a handover after all returns have landed;
        returns the current state when the handover is already settled or
        coverage is still incomplete.
        """
        handover = self.store.find_shift_handover_ref(ref)
        if handover is None:
            return {"status": "handover_not_found", "handover_id": ref}
        if handover.status in (HANDOVER_COMPLETED_REUSE, HANDOVER_COMPLETED_REBAKE):
            return {
                "status": "already_finalized",
                "handover": HandoverRecord.from_row(handover).to_dict(),
                "routing_decision": handover.routing_decision,
                "master_ledger": (
                    {"batch_key": handover.master_batch_key, "revision": handover.master_revision}
                    if handover.master_revision else None
                ),
            }
        if handover.open_count > 0 or handover.alarm_total == 0:
            return {
                "status": "not_complete",
                "handover": HandoverRecord.from_row(handover).to_dict(),
                "open_alarm_count": handover.open_count,
                "message": "coverage incomplete; unreviewed/old-process trays keep alarms open",
            }
        now = time.time()
        changed = self._process_changed(handover, ())
        mode = ROUTING_CREATE_REBAKE if changed else ROUTING_REUSE_ORIGINAL
        routing = decide_routing(coverage_complete=True, process_valid=True,
                                 same_process=not changed, rebake_requested=changed,
                                 open_count=0, alarm_total=handover.alarm_total)
        child_id = ""
        rebake_spec = None
        transfer_events: tuple[ClosureEventSpec, ...] = ()
        legacy_ids: tuple[int, ...] = ()
        admission: AdmissionSpec | None = None
        if mode == ROUTING_CREATE_REBAKE:
            child_id = f"{handover.handover_id}#REBAKE"
            rebake_key = f"{handover.source_batch_key}__rebake"
            admission = self._build_admission(handover=handover, events=(), payload={},
                                              batch_key=rebake_key, now=now)
            if self.store.get_shift_handover(child_id) is None:
                rebake_spec = self._build_rebake_spec(
                    child_id=child_id, rebake_key=rebake_key, handover=handover,
                    qualified_total=handover.closed_qualified_count,
                    reviewer=handover.operator, payload_digest=handover.payload_digest,
                    now=now, note="System-created re-bake record via explicit finalize",
                )
            transfer_events, legacy_ids = self._build_transfer_events(
                handover=handover, return_id=f"ROUTE:{handover.handover_id}",
                child_id=child_id, reviewer=handover.operator, now=now,
            )
            patch_status = HANDOVER_COMPLETED_REBAKE
            patch_decision = ROUTING_CREATE_REBAKE
            patch_routed = child_id
            patch_master = rebake_key
        else:
            master_key = f"{handover.source_batch_key}__rectify"
            admission = self._build_admission(handover=handover, events=(), payload={},
                                              batch_key=master_key, now=now)
            legacy_ids = self._closed_legacy_hold_ids(handover)
            patch_status = HANDOVER_COMPLETED_REUSE
            patch_decision = ROUTING_REUSE_ORIGINAL
            patch_routed = ""
            patch_master = master_key
        patch = self._build_patch(
            handover_id=handover.handover_id, return_delta=0, updated_at=now,
            status=patch_status, coverage_complete=True, routing_decision=patch_decision,
            routed_handover_id=patch_routed, master_batch_key=patch_master, finalized_at=now,
        )
        plan = ReturnApplyPlan(
            return_row=None, closure_events=(), handover_patch=patch,
            admission=admission, rebake_handover=rebake_spec,
            transfer_events=transfer_events, close_legacy_hold_ids=legacy_ids,
            legacy_closed_at=now if legacy_ids else None,
        )
        result = self.store.apply_return_plan(plan)
        fresh = result.handover or self.store.get_shift_handover(handover.handover_id)
        return {
            "status": result.status,
            "routing": routing.to_dict(),
            "routing_decision": mode,
            "handover": HandoverRecord.from_row(fresh).to_dict() if fresh else None,
            "master_ledger": (
                {"status": "committed", "batch_key": admission.batch_key,
                 "revision": result.admission_revision, "active_count": admission.active_count}
                if result.admission_revision is not None and admission is not None else None
            ),
            "rebake_handover_id": fresh.routed_handover_id if fresh else child_id or None,
            "message": result.message,
        }

    def run_alarm_memory_probe(
        self, sizes: Sequence[int] = (1_000, 10_000, 100_000), page_size: int = 500,
    ) -> AlarmMemoryReport:
        """Measure streaming-query peak memory across growing alarm histories.

        Each size gets a fresh in-memory ledger seeded *before* peak reset; the
        query path only ever holds one keyset page, so peak must not scale with
        historical alarm volume.
        """
        peak_by_size: dict[int, float] = {}
        scanned_by_size: dict[int, int] = {}
        for size in sizes:
            size = int(size)
            probe_store = SilkCkptStore(db_path=":memory:")
            try:
                probe_svc = ShiftHandoverService(
                    store=probe_store, policy=self.policy,
                    reduce_service=self._reduce, acc_service=self._acc,
                    ingest_service=self._ingest, norm_service=self._norm,
                )
                handover_count = max(1, min(50, size // max(1, page_size // 4)))
                probe_store.bulk_seed_alarm_cases(total=size, handover_count=handover_count)
                was_tracing = tracemalloc.is_tracing()
                if not was_tracing:
                    tracemalloc.start()
                tracemalloc.reset_peak()
                scanned = sum(1 for _ in probe_svc.stream_alarm_cases(batch_size=page_size))
                _current, peak_bytes = tracemalloc.get_traced_memory()
                if not was_tracing:
                    tracemalloc.stop()
                peak_by_size[size] = peak_bytes / 1024.0
                scanned_by_size[size] = scanned
            finally:
                probe_store.close()
        ordered = sorted(peak_by_size)
        low = max(1.0, peak_by_size[ordered[0]])
        high = peak_by_size[ordered[-1]] if ordered else low
        growth = high / low
        return AlarmMemoryReport(
            sizes=tuple(int(s) for s in sizes), page_size=int(page_size),
            peak_kb_by_size=peak_by_size, scanned_by_size=scanned_by_size,
            growth_ratio=growth, bounded_ok=growth <= 2.5 and all(
                scanned_by_size[int(s)] == int(s) for s in sizes),
        )
