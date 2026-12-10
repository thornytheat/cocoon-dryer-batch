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
- `scorch_holds`: `hold_id` (PK), `batch_key`, `lot_id`, `tier_id`, `tray_index`, `risk_score`, `reason`, `created_at`.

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

## 4. CLI Commands

- `python3 -m cocoon_dryer_batch.cli demo`: executes a complete multi-tier lot commit, scorch hold check, retraction, and rollback walkthrough, emitting structured JSON.
- `python3 -m cocoon_dryer_batch.cli bench --items 600 --batches 12`: measures throughput (`items_per_sec`), `p95_ms`, and `peak_memory_kb`.
- `python3 -m cocoon_dryer_batch.cli fault-replay`: verifies parity across 6 execution topologies plus stale-revision, late-retraction, and rollback accumulator isolation scenarios.
- `python3 -m cocoon_dryer_batch.cli serve --host 0.0.0.0 --port 8080`: starts the threaded HTTP API server.

## 5. Planned Phase-2 Enhancements

- Add batch compression codecs for `reduction_json` archival when shift histories exceed 100,000 commits.
- Support read-only query filters (`tier_id`, `status`) on `GET /api/v1/dryer/revisions`.
