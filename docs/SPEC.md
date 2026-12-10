# Technical Specification & Contracts

## 1. Domain Data Records

### TraySample (`tray_lot_ingest.contracts`)

| Field | Type | Description |
| --- | --- | --- |
| `lot_id` | `str` | Cocoon batch lot identifier. |
| `tier_id` | `int` | Vertical oven drying tier (`>= 1`). |
| `tray_index` | `int` | Physical tray slot within the tier. |
| `stage_ts` | `int` | Elapsed drying time in seconds. |
| `wet_bulb_c` | `float` | Wet-bulb temperature reading in Celsius. |
| `mass_loss_g` | `float` | Measured moisture mass loss in grams. |
| `airflow_mps` | `float` | Bed airflow velocity in meters per second. |
| `weight_kg` | `float` | Effective cocoon mass weight (`> 0` for active trays). |
| `is_padding` | `bool` | Marks empty alignment slots excluded from reduction. |
| `sensor_ok` | `bool` | Marks sensor health; `false` trays are excluded. |
| `profile_rev` | `int` | Drying-profile calibration revision tag. |

## 2. SQLite Schema (`silk_ckpt_store`)

SQLite connections enable `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `PRAGMA foreign_keys=ON`, and `PRAGMA busy_timeout=5000`.

- `meta_head`: single-row table storing `head_revision` for optimistic lock checks inside `BEGIN IMMEDIATE`.
- `dryer_revisions`: `revision` (PK), `step_count`, `w_wet_bulb`, `w_mass_loss`, `w_airflow`, `total_active_trays`, `exact_digest`, `created_at`, `parent_revision`, `status`.
- `tray_batches`: `batch_key` (PK), `revision`, `status` (`committed` / `retracted`), `active_count`, `quarantined_count`, `payload_digest`, `reduction_json`, `committed_at`.
- `scorch_holds`: `hold_id` (PK), `batch_key`, `lot_id`, `tier_id`, `tray_index`, `risk_score`, `reason`, `created_at`, plus closure lifecycle columns `status` (`open` / `closed`), `handover_id`, `closed_at` (added by idempotent migration).
- `shift_handovers`: `handover_id` (PK), `shift_key`, `source_batch_key` (unique for `record_kind='original'`), `lot_id`, `status` (`rejected` / `rectifying` / `completed_reuse` / `completed_rebake`), `record_kind` (`original` / `rebake`), `parent_handover_id`, `governing_profile_rev`, `expected_profile_rev`, `cutoff_ts`, `alarm_total`, `open_count`, `closed_qualified_count`, `closed_rejected_count`, `invalid_process_count`, `return_count`, `coverage_complete`, `routing_decision` (`pending` / `reuse_original_handover` / `create_rebake_record`), `routed_handover_id`, `master_batch_key`, `master_revision`, `operator`, `note`, `payload_digest`, `created_at`, `updated_at`, `finalized_at`.
- `alarm_cases`: `case_id` (PK autoincrement), `handover_id`, `source_batch_key`, `legacy_hold_id`, `lot_id`, `tier_id`, `tray_index`, `tray_key`, `alarm_kind` (`scorch` / `stale_profile`), `reason`, `risk_score`, `origin_profile_rev`, `status` (`open` / `closed_qualified` / `closed_rejected`), `closure_id`, `first_seen_at`, `closed_at`, with `UNIQUE(handover_id, tray_key)`.
- `rectification_returns`: `return_id` (PK, client idempotency key), `handover_id`, `rebake_handover_id`, `seq`, `profile_rev`, `process_valid`, `reviewer`, `item_count`, `qualified_count`, `rejected_count`, `invalid_count`, `payload_digest`, `status`, `coverage_complete`, `routing_decision`, `created_at`.
- `closure_ledger`: append-only 销案账 rows: `closure_id` (PK), `return_id`, `handover_id`, `case_id`, `tray_key`, `item_seq`, `verdict`, `review_profile_rev`, `process_valid`, `action` (`close_qualified` / `close_rejected` / `hold_invalid_process` / `reaffirm_review` / `transfer_to_rebake`), `before_status`, `after_status`, `closure_kind` (`review` / `transfer_rebake`), `reviewer`, `detail_json`, `payload_digest`, `created_at`, with `UNIQUE(return_id, tray_key)` guaranteeing a retried return cannot close a case twice.

## 3. HTTP JSON API Specification

### `GET /healthz`
Returns `200 OK`:
```json
{"status": "ok", "service": "cocoon_dryer_batch", "head_revision": 0}
```

### `GET /routes`
Returns `200 OK` with an array of `{method, path, summary}` entries.

### `POST /api/v1/dryer/commit`
Request body:
```json
{
  "batch_key": "spring-2026-t1-a",
  "cutoff_ts": 3600,
  "expected_revision": 0,
  "micro_batch_size": 2,
  "samples": [ ... ]
}
```
Responses:
- `200 OK`: `{"status": "committed" | "idempotent_replay", "revision": 1, "exact_digest": "...", "weights": [...], "quarantined_count": 0}`
- `409 Conflict`: `expected_revision` mismatch or `batch_key` payload mismatch.
- `422 Unprocessable Entity`: scorch quarantine ratio exceeded safety threshold (`batch_halted: true`).
- `400 Bad Request`: invalid JSON or missing required fields.

### `GET /api/v1/dryer/revisions`
Returns `200 OK` containing `head_revision`, `weight_state`, `revisions`, and `scorch_holds`.

### `POST /api/v1/dryer/rollback`
Request body: `{"target_revision": 0}` -> resets head revision and zeroes stale pending micro-batch accumulators.

### `POST /api/v1/dryer/retract`
Request body: `{"batch_key": "spring-2026-t1-a", "cutoff_ts": 3600, "samples": [...]}` -> retracts a committed lot using exact quantized subtraction and appends a compensated revision.

### Shift handover closure ledger (`/api/v1/shift/...`)

The same routes are also mounted under `/api/v1/handover`, `/api/v1/shift-handover`, `/api/v1/dryer/shift`, `/api/v1/dryer/handover`, and `/api/v1/closure` (singular resource names and `ledger`/`entries` aliases accepted).

- A `POST /api/v1/dryer/commit` that returns `422` with `status: "halted_scorch_guard"` now **persists** a `shift_handovers` row plus one `alarm_cases` row (and legacy `scorch_holds` row) per quarantined/stale tray. The 422 body adds `handover_id`, `alarm_case_count`, `evidence_persisted`, `shift_handover`, and `shift_alarms`. Retrying the same rejected `batch_key` is idempotent (`handover_replayed: true`) and never duplicates alarms. The commit body may additionally carry `operator`, `shift_key`, and `handover_id`.
- `POST /api/v1/shift/handovers`: explicit 交班入口. Body `{handover_id, source_batch_key, shift_key?, operator?, cutoff_ts?, governing_profile_rev?, expected_profile_rev?, alarms: [{lot_id, tier_id, tray_index, reason?, risk_score?, alarm_kind?, profile_rev?}]}` -> `200` with `{status: "opened" | "idempotent_replay", handover, alarms}`; digest collision -> `409`.
- `GET /api/v1/shift/handovers?status=&limit=&offset=` -> paged `{items, total, ...}` of handover records (each includes `closure_account` counts and `coverage_ratio`).
- `GET /api/v1/shift/handovers/{handover_id}` -> one handover (resolves by id, `shift_key`, or source batch key); unknown -> `404`.
- `POST /api/v1/shift/returns`: submit a staged rectification return (分批回传). Body:
  ```json
  {"return_id": "RET-20261210-001", "handover_id": "HO-batch-x", "reviewer": "乙",
   "seq": 1, "profile_rev": 2,
   "rebake_batch_key": "optional-rebake-batch", "rebake_handover_id": "optional-child-id",
   "items": [{"lot_id": "L", "tier_id": 1, "tray_index": 1, "verdict": "qualified", "profile_rev": 2}]}
  ```
  `verdict` accepts `qualified/pass/ok/合格/通过`, `rejected/fail/still_scorched/不合格/焦化/维持拒收` and compounds. An item whose `profile_rev !=` the policy current profile is **process-invalid**: its case stays `open` and an `hold_invalid_process` ledger event is appended. Items absent from a return (未复核盘) keep their cases open. Response is a `ReturnReceipt` with per-item outcomes, counts (`qualified_count`, `rejected_count`, `invalid_count`, ...), `open_alarm_count`, `coverage_complete`, `routing`, `routing_decision`, `handover_status`, optional `master_ledger`, and `rebake_handover_id`.
  - Same `return_id` + same normalized payload digest -> `200 {"status": "idempotent_replay", "replayed": true, "appended_closures": 0}`; same id different digest -> `409 {"status": "conflict"}`; unknown handover -> `404`.
  - When `open_count` reaches zero under valid process, the system settles once: `reuse_original_handover` closes on the original handover and admits all `closed_qualified` trays to the master ledger as batch `{source_batch_key}__rectify` (or caller `master_batch_key`) with a new `dryer_revisions`/`tray_batches` row; `create_rebake_record` (declared rebake marker or a valid-but-changed process profile vs `governing_profile_rev`) creates a linked `record_kind='rebake'` handover, admits qualified trays under the rebake batch, and appends `transfer_to_rebake` ledger events.
- `GET /api/v1/shift/alarms?handover_id=&status=&lot_id=&tier_id=&tray_index=&cursor=&limit=` -> keyset page `{items: [AlarmCase...], next_cursor, has_more, total, cursor, limit, summary}`. Queries use `case_id > cursor` with `LIMIT`; the service also exposes `stream_alarm_cases(batch_size=...)` so peak memory is one page regardless of historical alarm volume.
- `GET /api/v1/shift/closures?handover_id=&return_id=&cursor=&limit=` -> keyset page of append-only 销案账 entries (each with decoded `detail`).
- `POST /api/v1/shift/handovers/{handover_id}/finalize` -> re-evaluate and settle a handover whose returns have all landed; `not_complete` while open cases remain, `already_finalized` on repeat.

## 4. CLI Commands

- `python3 -m cocoon_dryer_batch.cli demo`: executes a complete multi-tier lot commit, scorch hold check, retraction, and rollback walkthrough, emitting structured JSON.
- `python3 -m cocoon_dryer_batch.cli bench --items 600 --batches 12`: measures throughput (`items_per_sec`), `p95_ms`, and `peak_memory_kb`.
- `python3 -m cocoon_dryer_batch.cli fault-replay`: verifies parity across 6 execution topologies plus stale-revision, late-retraction, and rollback accumulator isolation scenarios.
- `python3 -m cocoon_dryer_batch.cli shift-demo` (aliases `handover-demo`, `closure-demo`, `shift-ledger-demo`): end-to-end 交班销案账 walkthrough — halt evidence preservation, partial staged return with an old-process tray held open, retry idempotency, full review -> reuse original handover + master admission + zero open alarms, and a separate system-routed re-bake record; emits structured JSON with `checks.all_passed`.
- `python3 -m cocoon_dryer_batch.cli shift-memory-probe --sizes 1000,10000,100000 --page-size 500` (alias `alarm-memory-probe`): seeds growing alarm histories and streams the keyset alarm query under `tracemalloc`, reporting per-size peak KB and `memory_bounded_ok`.
- `python3 -m cocoon_dryer_batch.cli serve --host 0.0.0.0 --port 8080`: starts the threaded HTTP API server.

## 5. Planned Phase-2 Enhancements

- Add batch compression codecs for `reduction_json` archival when shift histories exceed 100,000 commits.
- Support read-only query filters (`tier_id`, `status`) on `GET /api/v1/dryer/revisions`.
