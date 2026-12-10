"""SQLite WAL checkpoint ledger with BEGIN IMMEDIATE locking and rollback isolation."""

from __future__ import annotations

import sqlite3
import threading
import time
from fractions import Fraction
from typing import Sequence

from ..airflow_step_acc.contracts import DryingWeightState
from ..scorch_drift_guard.contracts import TrayGuardDecision
from .contracts import (
    CommitResult,
    DryerRevisionRecord,
    RetractResult,
    RollbackResult,
    ScorchHoldRow,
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
"""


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
            return tuple(
                ScorchHoldRow(
                    hold_id=int(r["hold_id"]), batch_key=str(r["batch_key"]), lot_id=str(r["lot_id"]),
                    tier_id=int(r["tier_id"]), tray_index=int(r["tray_index"]),
                    risk_score=float(r["risk_score"]), reason=str(r["reason"]),
                    created_at=float(r["created_at"]),
                )
                for r in rows
            )
