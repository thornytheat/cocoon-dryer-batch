"""SQLite WAL checkpoint ledger with BEGIN IMMEDIATE locking and rollback isolation."""

from __future__ import annotations

import sqlite3
import threading
import time
from fractions import Fraction
from typing import Any, Sequence

from ..airflow_step_acc.contracts import DryingWeightState
from ..scorch_drift_guard.contracts import TrayGuardDecision
from .contracts import (
    AdmissionSpec,
    AlarmCaseRow,
    ClosureEventSpec,
    ClosureLedgerRow,
    CommitResult,
    DryerRevisionRecord,
    OpenHandoverResult,
    RectificationReturnRow,
    RetractResult,
    ReturnApplyPlan,
    ReturnApplyResult,
    ReturnRowSpec,
    RollbackResult,
    ScorchHoldRow,
    ShiftHandoverRow,
    TrayBatchLedgerRow,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dryer_revisions (
    revision INTEGER PRIMARY KEY, step_count INTEGER NOT NULL,
    w_wet_bulb REAL NOT NULL, w_mass_loss REAL NOT NULL, w_airflow REAL NOT NULL,
    total_active_trays INTEGER NOT NULL, exact_digest TEXT NOT NULL,
    created_at REAL NOT NULL, parent_revision INTEGER NOT NULL, status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta_head (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    head_revision INTEGER NOT NULL REFERENCES dryer_revisions(revision)
);
CREATE TABLE IF NOT EXISTS tray_batches (
    batch_key TEXT PRIMARY KEY, revision INTEGER NOT NULL, status TEXT NOT NULL,
    active_count INTEGER NOT NULL, quarantined_count INTEGER NOT NULL,
    payload_digest TEXT NOT NULL, reduction_json TEXT NOT NULL, committed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS scorch_holds (
    hold_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_key TEXT NOT NULL,
    lot_id TEXT NOT NULL, tier_id INTEGER NOT NULL, tray_index INTEGER NOT NULL,
    risk_score REAL NOT NULL, reason TEXT NOT NULL, created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS shift_handovers (
    handover_id TEXT PRIMARY KEY, shift_key TEXT NOT NULL DEFAULT '',
    source_batch_key TEXT NOT NULL, lot_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL, record_kind TEXT NOT NULL DEFAULT 'original',
    parent_handover_id TEXT NOT NULL DEFAULT '',
    governing_profile_rev INTEGER NOT NULL DEFAULT 1,
    expected_profile_rev INTEGER NOT NULL DEFAULT 1,
    cutoff_ts INTEGER NOT NULL DEFAULT 3600,
    alarm_total INTEGER NOT NULL DEFAULT 0, open_count INTEGER NOT NULL DEFAULT 0,
    closed_qualified_count INTEGER NOT NULL DEFAULT 0,
    closed_rejected_count INTEGER NOT NULL DEFAULT 0,
    invalid_process_count INTEGER NOT NULL DEFAULT 0,
    return_count INTEGER NOT NULL DEFAULT 0,
    coverage_complete INTEGER NOT NULL DEFAULT 0,
    routing_decision TEXT NOT NULL DEFAULT 'pending',
    routed_handover_id TEXT NOT NULL DEFAULT '',
    master_batch_key TEXT NOT NULL DEFAULT '', master_revision INTEGER NOT NULL DEFAULT 0,
    operator TEXT NOT NULL DEFAULT '', note TEXT NOT NULL DEFAULT '',
    payload_digest TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL, updated_at REAL NOT NULL, finalized_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_shift_handovers_original_source
    ON shift_handovers(source_batch_key) WHERE record_kind = 'original';
CREATE INDEX IF NOT EXISTS ix_shift_handovers_status ON shift_handovers(status);
CREATE INDEX IF NOT EXISTS ix_shift_handovers_parent ON shift_handovers(parent_handover_id);
CREATE TABLE IF NOT EXISTS alarm_cases (
    case_id INTEGER PRIMARY KEY AUTOINCREMENT,
    handover_id TEXT NOT NULL, source_batch_key TEXT NOT NULL,
    legacy_hold_id INTEGER,
    lot_id TEXT NOT NULL, tier_id INTEGER NOT NULL, tray_index INTEGER NOT NULL,
    tray_key TEXT NOT NULL, alarm_kind TEXT NOT NULL, reason TEXT NOT NULL,
    risk_score REAL NOT NULL, origin_profile_rev INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'open', closure_id INTEGER,
    first_seen_at REAL NOT NULL, closed_at REAL,
    UNIQUE(handover_id, tray_key)
);
CREATE INDEX IF NOT EXISTS ix_alarm_cases_handover_status
    ON alarm_cases(handover_id, status);
CREATE INDEX IF NOT EXISTS ix_alarm_cases_status ON alarm_cases(status);
CREATE INDEX IF NOT EXISTS ix_alarm_cases_tray
    ON alarm_cases(lot_id, tier_id, tray_index);
CREATE TABLE IF NOT EXISTS rectification_returns (
    return_id TEXT PRIMARY KEY, handover_id TEXT NOT NULL,
    rebake_handover_id TEXT NOT NULL DEFAULT '',
    seq INTEGER NOT NULL DEFAULT 0, profile_rev INTEGER NOT NULL,
    process_valid INTEGER NOT NULL, reviewer TEXT NOT NULL DEFAULT '',
    item_count INTEGER NOT NULL DEFAULT 0, qualified_count INTEGER NOT NULL DEFAULT 0,
    rejected_count INTEGER NOT NULL DEFAULT 0, invalid_count INTEGER NOT NULL DEFAULT 0,
    payload_digest TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'applied',
    coverage_complete INTEGER NOT NULL DEFAULT 0,
    routing_decision TEXT NOT NULL DEFAULT 'pending', created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_returns_handover ON rectification_returns(handover_id, created_at);
CREATE TABLE IF NOT EXISTS closure_ledger (
    closure_id INTEGER PRIMARY KEY AUTOINCREMENT,
    return_id TEXT NOT NULL, handover_id TEXT NOT NULL, case_id INTEGER NOT NULL,
    tray_key TEXT NOT NULL, item_seq INTEGER NOT NULL DEFAULT 0,
    verdict TEXT NOT NULL, review_profile_rev INTEGER NOT NULL,
    process_valid INTEGER NOT NULL, action TEXT NOT NULL,
    before_status TEXT NOT NULL, after_status TEXT NOT NULL,
    closure_kind TEXT NOT NULL DEFAULT 'review', reviewer TEXT NOT NULL DEFAULT '',
    detail_json TEXT NOT NULL DEFAULT '{}', payload_digest TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    UNIQUE(return_id, tray_key)
);
CREATE INDEX IF NOT EXISTS ix_closure_handover_id ON closure_ledger(handover_id, closure_id);
CREATE INDEX IF NOT EXISTS ix_closure_return ON closure_ledger(return_id);
CREATE INDEX IF NOT EXISTS ix_closure_case ON closure_ledger(case_id);
"""

# Columns added to the legacy scorch_holds table for closure lifecycle tracking.
_SCORCH_HOLD_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("status", "TEXT NOT NULL DEFAULT 'open'"),
    ("handover_id", "TEXT NOT NULL DEFAULT ''"),
    ("closed_at", "REAL"),
)


def _clean_weight_state(
    revision: int, step_count: int, weights: tuple[float, float, float]
) -> DryingWeightState:
    zero = Fraction(0, 1)
    return DryingWeightState(
        revision=revision, step_count=step_count, weights=weights,
        accum_grad_exact=(zero, zero, zero), accum_mass_exact=zero,
        accum_micro_steps=0, last_grad_norm=0.0, was_clipped=False,
    )


def _row_to_rev(r: sqlite3.Row) -> DryerRevisionRecord:
    return DryerRevisionRecord(
        revision=int(r["revision"]), step_count=int(r["step_count"]),
        weights=(float(r["w_wet_bulb"]), float(r["w_mass_loss"]), float(r["w_airflow"])),
        total_active_trays=int(r["total_active_trays"]), exact_digest=str(r["exact_digest"]),
        created_at=float(r["created_at"]), parent_revision=int(r["parent_revision"]),
        status=str(r["status"]),
    )


def _row_to_batch(r: sqlite3.Row) -> TrayBatchLedgerRow:
    return TrayBatchLedgerRow(
        batch_key=str(r["batch_key"]), revision=int(r["revision"]), status=str(r["status"]),
        active_count=int(r["active_count"]), quarantined_count=int(r["quarantined_count"]),
        payload_digest=str(r["payload_digest"]), reduction_json=str(r["reduction_json"]),
        committed_at=float(r["committed_at"]),
    )


def _row_to_hold(r: sqlite3.Row) -> ScorchHoldRow:
    keys = r.keys()
    return ScorchHoldRow(
        hold_id=int(r["hold_id"]), batch_key=str(r["batch_key"]), lot_id=str(r["lot_id"]),
        tier_id=int(r["tier_id"]), tray_index=int(r["tray_index"]),
        risk_score=float(r["risk_score"]), reason=str(r["reason"]),
        created_at=float(r["created_at"]),
        status=str(r["status"]) if "status" in keys else "open",
        handover_id=str(r["handover_id"]) if "handover_id" in keys else "",
        closed_at=(float(r["closed_at"]) if "closed_at" in keys and r["closed_at"] is not None else None),
    )


def _row_to_handover(r: sqlite3.Row) -> ShiftHandoverRow:
    return ShiftHandoverRow(
        handover_id=str(r["handover_id"]), shift_key=str(r["shift_key"]),
        source_batch_key=str(r["source_batch_key"]), lot_id=str(r["lot_id"]),
        status=str(r["status"]), record_kind=str(r["record_kind"]),
        parent_handover_id=str(r["parent_handover_id"]),
        governing_profile_rev=int(r["governing_profile_rev"]),
        expected_profile_rev=int(r["expected_profile_rev"]), cutoff_ts=int(r["cutoff_ts"]),
        alarm_total=int(r["alarm_total"]), open_count=int(r["open_count"]),
        closed_qualified_count=int(r["closed_qualified_count"]),
        closed_rejected_count=int(r["closed_rejected_count"]),
        invalid_process_count=int(r["invalid_process_count"]),
        return_count=int(r["return_count"]), coverage_complete=bool(int(r["coverage_complete"])),
        routing_decision=str(r["routing_decision"]), routed_handover_id=str(r["routed_handover_id"]),
        master_batch_key=str(r["master_batch_key"]), master_revision=int(r["master_revision"]),
        operator=str(r["operator"]), note=str(r["note"]), payload_digest=str(r["payload_digest"]),
        created_at=float(r["created_at"]), updated_at=float(r["updated_at"]),
        finalized_at=(float(r["finalized_at"]) if r["finalized_at"] is not None else None),
    )


def _row_to_alarm_case(r: sqlite3.Row) -> AlarmCaseRow:
    return AlarmCaseRow(
        case_id=int(r["case_id"]), handover_id=str(r["handover_id"]),
        source_batch_key=str(r["source_batch_key"]),
        legacy_hold_id=(int(r["legacy_hold_id"]) if r["legacy_hold_id"] is not None else None),
        lot_id=str(r["lot_id"]), tier_id=int(r["tier_id"]), tray_index=int(r["tray_index"]),
        tray_key=str(r["tray_key"]), alarm_kind=str(r["alarm_kind"]), reason=str(r["reason"]),
        risk_score=float(r["risk_score"]), origin_profile_rev=int(r["origin_profile_rev"]),
        status=str(r["status"]),
        closure_id=(int(r["closure_id"]) if r["closure_id"] is not None else None),
        first_seen_at=float(r["first_seen_at"]),
        closed_at=(float(r["closed_at"]) if r["closed_at"] is not None else None),
    )


def _row_to_return(r: sqlite3.Row) -> RectificationReturnRow:
    return RectificationReturnRow(
        return_id=str(r["return_id"]), handover_id=str(r["handover_id"]),
        rebake_handover_id=str(r["rebake_handover_id"]), seq=int(r["seq"]),
        profile_rev=int(r["profile_rev"]), process_valid=bool(int(r["process_valid"])),
        reviewer=str(r["reviewer"]), item_count=int(r["item_count"]),
        qualified_count=int(r["qualified_count"]), rejected_count=int(r["rejected_count"]),
        invalid_count=int(r["invalid_count"]), payload_digest=str(r["payload_digest"]),
        status=str(r["status"]), coverage_complete=bool(int(r["coverage_complete"])),
        routing_decision=str(r["routing_decision"]), created_at=float(r["created_at"]),
    )


def _row_to_closure(r: sqlite3.Row) -> ClosureLedgerRow:
    return ClosureLedgerRow(
        closure_id=int(r["closure_id"]), return_id=str(r["return_id"]),
        handover_id=str(r["handover_id"]), case_id=int(r["case_id"]),
        tray_key=str(r["tray_key"]), item_seq=int(r["item_seq"]),
        verdict=str(r["verdict"]), review_profile_rev=int(r["review_profile_rev"]),
        process_valid=bool(int(r["process_valid"])), action=str(r["action"]),
        before_status=str(r["before_status"]), after_status=str(r["after_status"]),
        closure_kind=str(r["closure_kind"]), reviewer=str(r["reviewer"]),
        detail_json=str(r["detail_json"]), payload_digest=str(r["payload_digest"]),
        created_at=float(r["created_at"]),
    )


class SilkCkptStore:
    """Transactional SQLite WAL store for revisions, batches, and scorch holds."""

    def __init__(self, db_path: str = ":memory:", initial_weights: tuple[float, float, float] = (1.0, 1.0, 1.0)) -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        for pragma in ("journal_mode=WAL", "synchronous=NORMAL", "foreign_keys=ON", "busy_timeout=5000"):
            self._conn.execute(f"PRAGMA {pragma}")
        self._init_schema(initial_weights)

    def _init_schema(self, initial_weights: tuple[float, float, float]) -> None:
        with self._lock:
            self._conn.executescript(_SCHEMA_SQL)
            for column, declaration in _SCORCH_HOLD_MIGRATIONS:
                try:
                    self._conn.execute(
                        f"ALTER TABLE scorch_holds ADD COLUMN {column} {declaration}"
                    )
                except sqlite3.OperationalError:
                    # Column already present in a database created by a newer revision.
                    pass
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if self._conn.execute("SELECT 1 FROM meta_head WHERE singleton_id = 1").fetchone() is None:
                    now = time.time()
                    self._conn.execute(
                        "INSERT INTO dryer_revisions VALUES (0, 0, ?, ?, ?, 0, 'genesis', ?, 0, 'active')",
                        (initial_weights[0], initial_weights[1], initial_weights[2], now),
                    )
                    self._conn.execute("INSERT INTO meta_head VALUES (1, 0)")
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row is not None else "unknown"

    def _read_head_unlocked(self) -> DryerRevisionRecord:
        row = self._conn.execute(
            "SELECT r.* FROM dryer_revisions r JOIN meta_head m ON r.revision = m.head_revision WHERE m.singleton_id = 1"
        ).fetchone()
        assert row is not None
        return _row_to_rev(row)

    def get_head_record(self) -> DryerRevisionRecord:
        with self._lock:
            return self._read_head_unlocked()

    def get_head_state(self) -> DryingWeightState:
        h = self.get_head_record()
        return _clean_weight_state(h.revision, h.step_count, h.weights)

    def commit_batch(
        self, batch_key: str, expected_revision: int, new_weight_state: DryingWeightState,
        active_count: int, quarantined_count: int, payload_digest: str,
        exact_digest: str, reduction_json: str, hold_decisions: Sequence[TrayGuardDecision] = (),
    ) -> CommitResult:
        """Commit a batch atomically with BEGIN IMMEDIATE optimistic locking."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute("SELECT * FROM tray_batches WHERE batch_key = ?", (batch_key,)).fetchone()
                head = self._read_head_unlocked()

                if existing is not None:
                    if str(existing["payload_digest"]) == payload_digest:
                        rev_row = self._conn.execute(
                            "SELECT * FROM dryer_revisions WHERE revision = ?", (int(existing["revision"]),)
                        ).fetchone()
                        self._conn.execute("COMMIT")
                        rec = _row_to_rev(rev_row)
                        return CommitResult(
                            "idempotent_replay", rec.revision, batch_key,
                            _clean_weight_state(rec.revision, rec.step_count, rec.weights),
                            "batch_key already committed with matching digest",
                        )
                    self._conn.execute("ROLLBACK")
                    return CommitResult(
                        "conflict", head.revision, batch_key,
                        _clean_weight_state(head.revision, head.step_count, head.weights),
                        "batch_key collision with different payload digest",
                    )

                if expected_revision != head.revision:
                    self._conn.execute("ROLLBACK")
                    return CommitResult(
                        "conflict", head.revision, batch_key,
                        _clean_weight_state(head.revision, head.step_count, head.weights),
                        f"optimistic lock mismatch: expected={expected_revision}, current={head.revision}",
                    )

                next_rev = int(self._conn.execute("SELECT MAX(revision) FROM dryer_revisions").fetchone()[0]) + 1
                now = time.time()
                w = new_weight_state.weights
                self._conn.execute(
                    "INSERT INTO dryer_revisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'active')",
                    (next_rev, new_weight_state.step_count, w[0], w[1], w[2],
                     head.total_active_trays + active_count, exact_digest, now, head.revision),
                )
                self._conn.execute("UPDATE meta_head SET head_revision = ? WHERE singleton_id = 1", (next_rev,))
                self._conn.execute(
                    "INSERT INTO tray_batches VALUES (?, ?, 'committed', ?, ?, ?, ?, ?)",
                    (batch_key, next_rev, active_count, quarantined_count, payload_digest, reduction_json, now),
                )
                for dec in hold_decisions:
                    if dec.action in ("quarantine", "reject_stale_profile"):
                        self._conn.execute(
                            "INSERT INTO scorch_holds (batch_key, lot_id, tier_id, tray_index, risk_score, reason, created_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?)",
                            (batch_key, dec.lot_id, dec.tier_id, dec.tray_index, dec.risk_score, dec.reason, now),
                        )
                self._conn.execute("COMMIT")
                return CommitResult(
                    "committed", next_rev, batch_key,
                    _clean_weight_state(next_rev, new_weight_state.step_count, w),
                    "batch committed",
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def rollback_to_revision(self, target_revision: int) -> RollbackResult:
        """Roll back ledger head to target_revision and isolate stale accumulators."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                head = self._read_head_unlocked()
                target = self._conn.execute(
                    "SELECT * FROM dryer_revisions WHERE revision = ?", (target_revision,)
                ).fetchone()
                if target is None or target_revision > head.revision:
                    self._conn.execute("ROLLBACK")
                    return RollbackResult(
                        False, head.revision, target_revision, 0,
                        _clean_weight_state(head.revision, head.step_count, head.weights),
                        f"invalid rollback target_revision={target_revision}",
                    )
                cur = self._conn.execute(
                    "UPDATE dryer_revisions SET status = 'rolled_back' WHERE revision > ? AND status = 'active'",
                    (target_revision,),
                )
                rolled_back = cur.rowcount
                self._conn.execute(
                    "UPDATE tray_batches SET status = 'rolled_back' WHERE revision > ? AND status = 'committed'",
                    (target_revision,),
                )
                self._conn.execute("UPDATE dryer_revisions SET status = 'active' WHERE revision = ?", (target_revision,))
                self._conn.execute("UPDATE meta_head SET head_revision = ? WHERE singleton_id = 1", (target_revision,))
                self._conn.execute("COMMIT")
                rec = _row_to_rev(target)
                return RollbackResult(
                    True, head.revision, target_revision, rolled_back,
                    _clean_weight_state(rec.revision, rec.step_count, rec.weights),
                    "rolled back with stale accumulators cleared",
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def retract_batch(
        self, batch_key: str, retracted_weights: tuple[float, float, float],
        retracted_active_delta: int, retracted_digest: str,
    ) -> RetractResult:
        """Mark a late tray batch retracted and append a compensated revision."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                head = self._read_head_unlocked()
                row = self._conn.execute("SELECT * FROM tray_batches WHERE batch_key = ?", (batch_key,)).fetchone()
                if row is None:
                    self._conn.execute("ROLLBACK")
                    return RetractResult(
                        "not_found", batch_key, head.revision,
                        _clean_weight_state(head.revision, head.step_count, head.weights),
                        f"batch_key={batch_key} not found",
                    )
                if str(row["status"]) == "retracted":
                    self._conn.execute("COMMIT")
                    return RetractResult(
                        "already_retracted", batch_key, head.revision,
                        _clean_weight_state(head.revision, head.step_count, head.weights),
                        "batch already retracted",
                    )
                next_rev = int(self._conn.execute("SELECT MAX(revision) FROM dryer_revisions").fetchone()[0]) + 1
                now = time.time()
                rem_trays = max(0, head.total_active_trays - retracted_active_delta)
                self._conn.execute("UPDATE tray_batches SET status = 'retracted' WHERE batch_key = ?", (batch_key,))
                self._conn.execute(
                    "INSERT INTO dryer_revisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'active')",
                    (next_rev, head.step_count, retracted_weights[0], retracted_weights[1],
                     retracted_weights[2], rem_trays, retracted_digest, now, head.revision),
                )
                self._conn.execute("UPDATE meta_head SET head_revision = ? WHERE singleton_id = 1", (next_rev,))
                self._conn.execute("COMMIT")
                return RetractResult(
                    "retracted", batch_key, next_rev,
                    _clean_weight_state(next_rev, head.step_count, retracted_weights),
                    "late batch retracted cleanly",
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_batch(self, batch_key: str) -> TrayBatchLedgerRow | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tray_batches WHERE batch_key = ?", (batch_key,)).fetchone()
            return None if row is None else _row_to_batch(row)

    def list_revisions(self) -> tuple[DryerRevisionRecord, ...]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM dryer_revisions ORDER BY revision ASC").fetchall()
            return tuple(_row_to_rev(r) for r in rows)

    def list_active_batches(self) -> tuple[TrayBatchLedgerRow, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT b.* FROM tray_batches b JOIN dryer_revisions r ON b.revision = r.revision "
                "WHERE b.status = 'committed' AND r.status = 'active' ORDER BY b.revision ASC, b.batch_key ASC"
            ).fetchall()
            return tuple(_row_to_batch(r) for r in rows)

    def list_scorch_holds(self) -> tuple[ScorchHoldRow, ...]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM scorch_holds ORDER BY hold_id ASC").fetchall()
            return tuple(_row_to_hold(r) for r in rows)

    def count_open_scorch_holds(self) -> int:
        """Count legacy scorch holds still awaiting closure."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM scorch_holds WHERE status = 'open'"
            ).fetchone()
            return int(row["n"])

    # ------------------------------------------------------------------
    # Shift handover / alarm closure ledger
    # ------------------------------------------------------------------

    def open_shift_handover(
        self,
        *,
        handover_id: str,
        shift_key: str,
        source_batch_key: str,
        lot_id: str,
        operator: str,
        note: str,
        governing_profile_rev: int,
        expected_profile_rev: int,
        cutoff_ts: int,
        payload_digest: str,
        alarms: Sequence[dict[str, Any]],
        now: float | None = None,
    ) -> OpenHandoverResult:
        """Atomically open a shift handover and persist every per-tray alarm.

        Whole-batch rejection must never drop per-tray evidence: each alarm is
        written both to ``alarm_cases`` (lifecycle/销案账) and to the legacy
        ``scorch_holds`` audit table.  Opening is idempotent on
        ``handover_id`` / original ``source_batch_key`` with matching digest.
        """
        ts = time.time() if now is None else now
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM shift_handovers WHERE handover_id = ? "
                    "OR (source_batch_key = ? AND record_kind = 'original')",
                    (handover_id, source_batch_key),
                ).fetchone()
                if existing is not None:
                    if str(existing["payload_digest"]) == payload_digest:
                        cases = self._fetch_alarm_cases_unlocked(str(existing["handover_id"]))
                        self._conn.execute("COMMIT")
                        return OpenHandoverResult(
                            "idempotent_replay", _row_to_handover(existing), cases,
                            "shift handover already opened with matching alarm digest",
                        )
                    self._conn.execute("ROLLBACK")
                    return OpenHandoverResult(
                        "conflict", _row_to_handover(existing), (),
                        "handover/source_batch_key collision with different alarm digest",
                    )

                self._conn.execute(
                    "INSERT INTO shift_handovers ("
                    "handover_id, shift_key, source_batch_key, lot_id, status, record_kind, "
                    "parent_handover_id, governing_profile_rev, expected_profile_rev, cutoff_ts, "
                    "alarm_total, open_count, closed_qualified_count, closed_rejected_count, "
                    "invalid_process_count, return_count, coverage_complete, routing_decision, "
                    "routed_handover_id, master_batch_key, master_revision, operator, note, "
                    "payload_digest, created_at, updated_at, finalized_at) "
                    "VALUES (?, ?, ?, ?, 'rejected', 'original', '', ?, ?, ?, "
                    "?, ?, 0, 0, 0, 0, 0, 'pending', '', '', 0, ?, ?, ?, ?, ?, NULL)",
                    (
                        handover_id, shift_key or handover_id, source_batch_key, lot_id,
                        governing_profile_rev, expected_profile_rev, cutoff_ts,
                        len(alarms), len(alarms), operator, note, payload_digest, ts, ts,
                    ),
                )
                for alarm in alarms:
                    hold_cur = self._conn.execute(
                        "INSERT INTO scorch_holds (batch_key, lot_id, tier_id, tray_index, "
                        "risk_score, reason, created_at, status, handover_id, closed_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?, NULL)",
                        (
                            source_batch_key, str(alarm["lot_id"]), int(alarm["tier_id"]),
                            int(alarm["tray_index"]), float(alarm["risk_score"]),
                            str(alarm["reason"]), ts, handover_id,
                        ),
                    )
                    legacy_hold_id = int(hold_cur.lastrowid)
                    self._conn.execute(
                        "INSERT INTO alarm_cases (handover_id, source_batch_key, legacy_hold_id, "
                        "lot_id, tier_id, tray_index, tray_key, alarm_kind, reason, risk_score, "
                        "origin_profile_rev, status, closure_id, first_seen_at, closed_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', NULL, ?, NULL)",
                        (
                            handover_id, source_batch_key, legacy_hold_id,
                            str(alarm["lot_id"]), int(alarm["tier_id"]), int(alarm["tray_index"]),
                            str(alarm["tray_key"]), str(alarm.get("alarm_kind", "scorch")),
                            str(alarm["reason"]), float(alarm["risk_score"]),
                            int(alarm.get("origin_profile_rev", governing_profile_rev)), ts,
                        ),
                    )
                cases = self._fetch_alarm_cases_unlocked(handover_id)
                row = self._conn.execute(
                    "SELECT * FROM shift_handovers WHERE handover_id = ?", (handover_id,)
                ).fetchone()
                self._conn.execute("COMMIT")
                return OpenHandoverResult("opened", _row_to_handover(row), cases, "shift handover opened")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def _fetch_alarm_cases_unlocked(self, handover_id: str) -> tuple[AlarmCaseRow, ...]:
        rows = self._conn.execute(
            "SELECT * FROM alarm_cases WHERE handover_id = ? ORDER BY case_id ASC",
            (handover_id,),
        ).fetchall()
        return tuple(_row_to_alarm_case(r) for r in rows)

    def list_alarm_cases_for_handover(self, handover_id: str) -> tuple[AlarmCaseRow, ...]:
        """Return all alarm cases of one handover (bounded by the batch tray count)."""
        with self._lock:
            return self._fetch_alarm_cases_unlocked(handover_id)

    def iter_alarm_cases(
        self, *, handover_id: str | None = None, status: str | None = None,
        lot_id: str | None = None, tier_id: int | None = None, tray_index: int | None = None,
        page_size: int = 500,
    ):
        """Stream all matching alarm cases via keyset pages (memory-bounded)."""
        cursor = 0
        size = max(1, min(int(page_size), 1000))
        while True:
            rows, next_cursor = self.page_alarm_cases(
                handover_id=handover_id, status=status, lot_id=lot_id,
                tier_id=tier_id, tray_index=tray_index, cursor=cursor, limit=size,
            )
            for row in rows:
                yield row
            if next_cursor is None:
                break
            cursor = next_cursor

    def get_shift_handover(self, handover_id: str) -> ShiftHandoverRow | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM shift_handovers WHERE handover_id = ?", (handover_id,)
            ).fetchone()
            return None if row is None else _row_to_handover(row)

    def find_shift_handover_ref(self, ref: str) -> ShiftHandoverRow | None:
        """Resolve a handover by id, shift key, or source/re-bake batch key."""
        if not ref:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM shift_handovers WHERE handover_id = ? OR shift_key = ? "
                "OR source_batch_key = ? ORDER BY record_kind ASC, created_at ASC LIMIT 1",
                (ref, ref, ref),
            ).fetchone()
            return None if row is None else _row_to_handover(row)

    def list_shift_handovers(
        self, status: str | None = None, limit: int = 100, offset: int = 0,
    ) -> tuple[ShiftHandoverRow, ...]:
        limit = max(1, min(int(limit), 1000))
        offset = max(0, int(offset))
        with self._lock:
            if status:
                rows = self._conn.execute(
                    "SELECT * FROM shift_handovers WHERE status = ? "
                    "ORDER BY created_at DESC, handover_id DESC LIMIT ? OFFSET ?",
                    (status, limit, offset),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM shift_handovers ORDER BY created_at DESC, handover_id DESC "
                    "LIMIT ? OFFSET ?",
                    (limit, offset),
                ).fetchall()
            return tuple(_row_to_handover(r) for r in rows)

    def count_shift_handovers(self, status: str | None = None) -> int:
        with self._lock:
            if status:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS n FROM shift_handovers WHERE status = ?", (status,)
                ).fetchone()
            else:
                row = self._conn.execute("SELECT COUNT(*) AS n FROM shift_handovers").fetchone()
            return int(row["n"])

    def get_alarm_case_by_key(self, handover_id: str, tray_key: str) -> AlarmCaseRow | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM alarm_cases WHERE handover_id = ? AND tray_key = ?",
                (handover_id, tray_key),
            ).fetchone()
            return None if row is None else _row_to_alarm_case(row)

    def count_alarm_cases(
        self,
        handover_id: str | None = None, status: str | None = None,
        lot_id: str | None = None, tier_id: int | None = None, tray_index: int | None = None,
    ) -> int:
        clauses: list[str] = []
        params: list[Any] = []
        if handover_id:
            clauses.append("handover_id = ?"); params.append(handover_id)
        if status:
            clauses.append("status = ?"); params.append(status)
        if lot_id:
            clauses.append("lot_id = ?"); params.append(lot_id)
        if tier_id is not None:
            clauses.append("tier_id = ?"); params.append(int(tier_id))
        if tray_index is not None:
            clauses.append("tray_index = ?"); params.append(int(tray_index))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._lock:
            row = self._conn.execute(
                f"SELECT COUNT(*) AS n FROM alarm_cases{where}", params
            ).fetchone()
            return int(row["n"])

    def page_alarm_cases(
        self,
        *,
        handover_id: str | None = None, status: str | None = None,
        lot_id: str | None = None, tier_id: int | None = None, tray_index: int | None = None,
        cursor: int = 0, limit: int = 100,
    ) -> tuple[tuple[AlarmCaseRow, ...], int | None]:
        """Keyset-paginate alarm cases by ``case_id``; memory stays bounded.

        Returns at most ``limit`` rows and the next cursor (last ``case_id``)
        when more rows exist.  The query never materialises the full history.
        """
        page_size = max(1, min(int(limit), 1000))
        clauses = ["case_id > ?"]
        params: list[Any] = [int(cursor)]
        if handover_id:
            clauses.append("handover_id = ?"); params.append(handover_id)
        if status:
            clauses.append("status = ?"); params.append(status)
        if lot_id:
            clauses.append("lot_id = ?"); params.append(lot_id)
        if tier_id is not None:
            clauses.append("tier_id = ?"); params.append(int(tier_id))
        if tray_index is not None:
            clauses.append("tray_index = ?"); params.append(int(tray_index))
        where = " WHERE " + " AND ".join(clauses)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM alarm_cases{where} ORDER BY case_id ASC LIMIT ?",
                (*params, page_size + 1),
            ).fetchall()
        next_cursor: int | None = None
        if len(rows) > page_size:
            next_cursor = int(rows[page_size - 1]["case_id"])
            rows = rows[:page_size]
        return tuple(_row_to_alarm_case(r) for r in rows), next_cursor

    def list_closure_entries_for_handover(self, handover_id: str) -> tuple[ClosureLedgerRow, ...]:
        """Load the append-only closure account for one handover (bounded by its trays)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM closure_ledger WHERE handover_id = ? ORDER BY closure_id ASC",
                (handover_id,),
            ).fetchall()
            return tuple(_row_to_closure(r) for r in rows)

    def get_rectification_return(self, return_id: str) -> RectificationReturnRow | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM rectification_returns WHERE return_id = ?", (return_id,)
            ).fetchone()
            return None if row is None else _row_to_return(row)

    def page_closure_entries(
        self, *, handover_id: str | None = None, return_id: str | None = None,
        cursor: int = 0, limit: int = 100,
    ) -> tuple[tuple[ClosureLedgerRow, ...], int | None]:
        """Keyset-paginate the traceable closure ledger without loading history."""
        page_size = max(1, min(int(limit), 1000))
        clauses = ["closure_id > ?"]
        params: list[Any] = [int(cursor)]
        if handover_id:
            clauses.append("handover_id = ?"); params.append(handover_id)
        if return_id:
            clauses.append("return_id = ?"); params.append(return_id)
        where = " WHERE " + " AND ".join(clauses)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM closure_ledger{where} ORDER BY closure_id ASC LIMIT ?",
                (*params, page_size + 1),
            ).fetchall()
        next_cursor: int | None = None
        if len(rows) > page_size:
            next_cursor = int(rows[page_size - 1]["closure_id"])
            rows = rows[:page_size]
        return tuple(_row_to_closure(r) for r in rows), next_cursor

    def bulk_seed_alarm_cases(
        self, total: int, handover_count: int = 10, seed_prefix: str = "MEM-SEED",
    ) -> int:
        """Seed a large synthetic alarm history for memory-bound query probes."""
        if total < 0 or handover_count <= 0:
            raise ValueError("total must be >= 0 and handover_count positive")
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for h in range(handover_count):
                    hid = f"{seed_prefix}-HO-{h:05d}"
                    self._conn.execute(
                        "INSERT OR IGNORE INTO shift_handovers ("
                        "handover_id, shift_key, source_batch_key, lot_id, status, record_kind, "
                        "parent_handover_id, governing_profile_rev, expected_profile_rev, cutoff_ts, "
                        "alarm_total, open_count, closed_qualified_count, closed_rejected_count, "
                        "invalid_process_count, return_count, coverage_complete, routing_decision, "
                        "routed_handover_id, master_batch_key, master_revision, operator, note, "
                        "payload_digest, created_at, updated_at, finalized_at) "
                        "VALUES (?, ?, ?, ?, 'rejected', 'original', '', 1, 1, 3600, "
                        "0, 0, 0, 0, 0, 0, 0, 'pending', '', '', 0, '', '', ?, ?, ?, NULL)",
                        (hid, hid, f"{seed_prefix}-BATCH-{h:05d}", f"LOT-{h}", f"seed-{h}", now, now),
                    )
                rows = [
                    (
                        f"{seed_prefix}-HO-{idx % handover_count:05d}",
                        f"{seed_prefix}-BATCH-{idx % handover_count:05d}", None,
                        f"LOT-{idx % handover_count}", (idx % 3) + 1, (idx // 3) + 1,
                        f"LOT-{idx % handover_count}|t{(idx % 3) + 1}|i{(idx // 3) + 1}-{idx}",
                        "scorch", "wet_bulb_scorch_limit", 10.0 + (idx % 50) / 10.0, 1,
                        "open", None, now, None,
                    )
                    for idx in range(total)
                ]
                self._conn.executemany(
                    "INSERT INTO alarm_cases (handover_id, source_batch_key, legacy_hold_id, "
                    "lot_id, tier_id, tray_index, tray_key, alarm_kind, reason, risk_score, "
                    "origin_profile_rev, status, closure_id, first_seen_at, closed_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                self._conn.execute("COMMIT")
                return total
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def apply_return_plan(self, plan: ReturnApplyPlan) -> ReturnApplyResult:
        """Apply a staged return, closures, routing, and master admission atomically."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if plan.return_row is not None:
                    existing_return = self._conn.execute(
                        "SELECT return_id FROM rectification_returns WHERE return_id = ?",
                        (plan.return_row.return_id,),
                    ).fetchone()
                    if existing_return is not None:
                        self._conn.execute("COMMIT")
                        return ReturnApplyResult(
                            "duplicate", plan.return_row.return_id, None,
                            self.get_shift_handover(plan.handover_patch.handover_id),
                            (), "return_id already applied",
                        )
                    rr = plan.return_row
                    self._conn.execute(
                        "INSERT INTO rectification_returns (return_id, handover_id, "
                        "rebake_handover_id, seq, profile_rev, process_valid, reviewer, item_count, "
                        "qualified_count, rejected_count, invalid_count, payload_digest, status, "
                        "coverage_complete, routing_decision, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            rr.return_id, rr.handover_id, rr.rebake_handover_id, rr.seq,
                            rr.profile_rev, 1 if rr.process_valid else 0, rr.reviewer,
                            rr.item_count, rr.qualified_count, rr.rejected_count, rr.invalid_count,
                            rr.payload_digest, rr.status, 1 if rr.coverage_complete else 0,
                            rr.routing_decision, rr.created_at,
                        ),
                    )

                closure_ids: list[int] = []
                for ev in plan.closure_events:
                    cur = self._conn.execute(
                        "INSERT INTO closure_ledger (return_id, handover_id, case_id, tray_key, "
                        "item_seq, verdict, review_profile_rev, process_valid, action, before_status, "
                        "after_status, closure_kind, reviewer, detail_json, payload_digest, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            ev.return_id, plan.handover_patch.handover_id, ev.case_id, ev.tray_key,
                            ev.item_seq, ev.verdict, ev.review_profile_rev,
                            1 if ev.process_valid else 0, ev.action, ev.before_status, ev.after_status,
                            ev.closure_kind, ev.reviewer, ev.detail_json, ev.payload_digest, time.time(),
                        ),
                    )
                    cid = int(cur.lastrowid)
                    closure_ids.append(cid)
                    if ev.update_case and ev.case_id:
                        self._conn.execute(
                            "UPDATE alarm_cases SET status = ?, closed_at = COALESCE(?, closed_at), "
                            "closure_id = ? WHERE case_id = ?",
                            (ev.after_status, ev.closed_at, cid, ev.case_id),
                        )

                for ev in plan.transfer_events:
                    cur = self._conn.execute(
                        "INSERT INTO closure_ledger (return_id, handover_id, case_id, tray_key, "
                        "item_seq, verdict, review_profile_rev, process_valid, action, before_status, "
                        "after_status, closure_kind, reviewer, detail_json, payload_digest, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            ev.return_id, plan.handover_patch.handover_id, ev.case_id, ev.tray_key,
                            ev.item_seq, ev.verdict, ev.review_profile_rev,
                            1 if ev.process_valid else 0, ev.action, ev.before_status, ev.after_status,
                            ev.closure_kind, ev.reviewer, ev.detail_json, ev.payload_digest, time.time(),
                        ),
                    )
                    closure_ids.append(int(cur.lastrowid))

                if plan.close_legacy_hold_ids:
                    placeholders = ",".join("?" for _ in plan.close_legacy_hold_ids)
                    self._conn.execute(
                        f"UPDATE scorch_holds SET status = 'closed', closed_at = ? "
                        f"WHERE hold_id IN ({placeholders})",
                        (plan.legacy_closed_at, *plan.close_legacy_hold_ids),
                    )

                admission_revision: int | None = None
                master_batch_key = plan.handover_patch.master_batch_key or ""
                if plan.admission is not None:
                    adm: AdmissionSpec = plan.admission
                    head = self._read_head_unlocked()
                    if adm.expected_revision != head.revision:
                        self._conn.execute("ROLLBACK")
                        return ReturnApplyResult(
                            "conflict_revision",
                            plan.return_row.return_id if plan.return_row else "",
                            None, None, (),
                            f"optimistic lock mismatch for master admission: "
                            f"expected={adm.expected_revision}, current={head.revision}",
                        )
                    next_rev = int(
                        self._conn.execute("SELECT MAX(revision) FROM dryer_revisions").fetchone()[0]
                    ) + 1
                    w = adm.weight_state.weights
                    now = time.time()
                    self._conn.execute(
                        "INSERT INTO dryer_revisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'active')",
                        (next_rev, adm.weight_state.step_count, w[0], w[1], w[2],
                         head.total_active_trays + adm.active_count, adm.exact_digest,
                         now, head.revision),
                    )
                    self._conn.execute(
                        "UPDATE meta_head SET head_revision = ? WHERE singleton_id = 1", (next_rev,)
                    )
                    self._conn.execute(
                        "INSERT INTO tray_batches VALUES (?, ?, 'committed', ?, 0, ?, ?, ?)",
                        (adm.batch_key, next_rev, adm.active_count, adm.payload_digest,
                         adm.reduction_json, now),
                    )
                    admission_revision = next_rev
                    master_batch_key = adm.batch_key

                if plan.rebake_handover is not None:
                    rb = plan.rebake_handover
                    self._conn.execute(
                        "INSERT INTO shift_handovers ("
                        "handover_id, shift_key, source_batch_key, lot_id, status, record_kind, "
                        "parent_handover_id, governing_profile_rev, expected_profile_rev, cutoff_ts, "
                        "alarm_total, open_count, closed_qualified_count, closed_rejected_count, "
                        "invalid_process_count, return_count, coverage_complete, routing_decision, "
                        "routed_handover_id, master_batch_key, master_revision, operator, note, "
                        "payload_digest, created_at, updated_at, finalized_at) "
                        "VALUES (?, ?, ?, ?, 'completed_rebake', 'rebake', ?, ?, ?, ?, "
                        "0, 0, ?, 0, 0, 0, 1, 'create_rebake_record', '', ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            rb.handover_id, rb.shift_key, rb.source_batch_key, rb.lot_id,
                            plan.handover_patch.handover_id,
                            rb.governing_profile_rev, rb.expected_profile_rev, rb.cutoff_ts,
                            rb.qualified_count, master_batch_key,
                            admission_revision or 0, rb.operator, rb.note, rb.payload_digest,
                            rb.created_at, rb.created_at, rb.created_at,
                        ),
                    )

                patch = plan.handover_patch
                set_clauses = [
                    "open_count = MAX(0, open_count + ?)",
                    "closed_qualified_count = closed_qualified_count + ?",
                    "closed_rejected_count = closed_rejected_count + ?",
                    "invalid_process_count = invalid_process_count + ?",
                    "return_count = return_count + ?",
                    "updated_at = ?",
                ]
                params: list[Any] = [
                    patch.open_delta, patch.qualified_delta, patch.rejected_delta,
                    patch.invalid_delta, patch.return_delta,
                    patch.updated_at or time.time(),
                ]
                if patch.status is not None:
                    set_clauses.append("status = ?"); params.append(patch.status)
                if patch.coverage_complete is not None:
                    set_clauses.append("coverage_complete = ?")
                    params.append(1 if patch.coverage_complete else 0)
                if patch.routing_decision is not None:
                    set_clauses.append("routing_decision = ?"); params.append(patch.routing_decision)
                if patch.routed_handover_id is not None:
                    set_clauses.append("routed_handover_id = ?"); params.append(patch.routed_handover_id)
                if patch.master_batch_key is not None or plan.admission is not None:
                    set_clauses.append("master_batch_key = ?"); params.append(master_batch_key)
                if admission_revision is not None:
                    set_clauses.append("master_revision = ?"); params.append(admission_revision)
                if patch.finalized_at is not None:
                    set_clauses.append("finalized_at = ?"); params.append(patch.finalized_at)
                params.append(patch.handover_id)
                self._conn.execute(
                    f"UPDATE shift_handovers SET {', '.join(set_clauses)} WHERE handover_id = ?",
                    params,
                )

                row = self._conn.execute(
                    "SELECT * FROM shift_handovers WHERE handover_id = ?",
                    (patch.handover_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return ReturnApplyResult(
                    "applied",
                    plan.return_row.return_id if plan.return_row else "",
                    admission_revision,
                    _row_to_handover(row) if row is not None else None,
                    tuple(closure_ids), "return applied atomically",
                )
            except sqlite3.IntegrityError as exc:
                self._conn.execute("ROLLBACK")
                return ReturnApplyResult(
                    "duplicate",
                    plan.return_row.return_id if plan.return_row else "",
                    None, self.get_shift_handover(plan.handover_patch.handover_id), (),
                    f"unique constraint violation: {exc}",
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
