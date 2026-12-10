> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Cocoon Dryer Batch Alignment Service

Deterministic multi-tier micro-batch moisture aggregation, exact zone reduction, and versioned checkpointing for constant-temperature silkworm cocoon drying rooms (`cocoon_dryer_batch`). Built solely on the Python 3.11 standard library with zero third-party packages.

## Quickstart

Run the full unit test suite directly with Python 3.11+:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
pytest -q
```

Run the CLI diagnostic, benchmark, and fault-replay probes:

```bash
PYTHONPATH=src python3 -m cocoon_dryer_batch.cli demo
PYTHONPATH=src python3 -m cocoon_dryer_batch.cli bench --items 600 --batches 12
PYTHONPATH=src python3 -m cocoon_dryer_batch.cli fault-replay
```

Start the local HTTP service on port `8080`:

```bash
PYTHONPATH=src python3 -m cocoon_dryer_batch.cli serve --host 127.0.0.1 --port 8080
```

## Architecture & Modules

The package under `src/cocoon_dryer_batch/` is organized into eight strictly acyclic domain subpackages plus the top-level orchestration (`pipeline.py`), HTTP API (`http_api.py`), and CLI (`cli.py`):

| Subpackage | Responsibility |
| --- | --- |
| `tray_lot_ingest` | Causal drying-stage cutoff filtering, empty-tray/padding/sentinel mask exclusion, and canonical tier-tray ordering. |
| `moisture_curve_norm` | Offset-shifted centered standardization for wet-bulb humidity, tray mass loss, and bed airflow; zero-spread and empty-tier guards; overflow-safe extreme-heat confidence weighting. |
| `oven_zone_reduce` | Exact `fractions.Fraction`-backed quantized zone-tree aggregation across drying tiers guaranteeing identical results across single-tray, micro-batch, full-batch, shuffled, multi-zone, and padded topologies as well as exact late-tray retraction. |
| `airflow_step_acc` | Micro-batch drying-curve weight accumulation with L2 gradient norm clipping, stage-wise learning-rate decay, and revision fencing. |
| `scorch_drift_guard` | Scorched-tray hotspot attenuation and quarantine gating, numerically safe extreme risk normalization, and stale drying-profile rejection. |
| `silk_ckpt_store` | SQLite WAL ledger (`dryer_revisions`, `tray_batches`, `scorch_holds`) plus the shift handover tables (`shift_handovers`, `alarm_cases`, `rectification_returns`, `closure_ledger`) with `BEGIN IMMEDIATE` optimistic locking, idempotent batch commits, late-tray retraction, and rollback isolating stale accumulators. |
| `shift_handover` | Shift-handover 交班台账 and traceable 销案账: persists every per-tray alarm on whole-batch rejection, applies idempotent staged rectification returns, keeps unreviewed/old-process trays open, admits fully reviewed qualified trays to the master ledger only at complete coverage, clears alarms to zero, and routes settlement to the original handover or a linked separate 复烘记录 by coverage and process validity; keyset-paged/streaming alarm queries keep peak memory independent of history size. |
| `drying_audit_probe` | Multi-topology parity verification and `tracemalloc`-based linear memory baseline checks. |

Detailed architecture decisions and data/API contracts are documented in [docs/DESIGN.md](docs/DESIGN.md) and [docs/SPEC.md](docs/SPEC.md).

## HTTP API

| Method & Path | Purpose |
| --- | --- |
| `GET /healthz` | Liveness check returning service status and active head revision. |
| `GET /routes` | Lists all registered HTTP routes and methods. |
| `POST /api/v1/dryer/commit` | Ingests, normalizes, guards, reduces, and commits a tray lot under optimistic revision locking; a 422 whole-batch scorch rejection now also persists the shift handover and every per-tray alarm. |
| `GET /api/v1/dryer/revisions` | Returns active revision history, current weights, recorded scorch holds, and the shift alarm summary. |
| `POST /api/v1/dryer/rollback` | Rolls back the ledger to a target revision and clears pending micro-batch accumulators. |
| `POST /api/v1/dryer/retract` | Applies exact quantized retraction for a previously committed late tray lot. |
| `POST /api/v1/shift/handovers` | Opens a shift handover with explicit per-tray alarm evidence. |
| `GET /api/v1/shift/handovers` / `GET /api/v1/shift/handovers/{id}` | Lists / fetches handover records with closure progress and routing. |
| `POST /api/v1/shift/returns` | Submits an idempotent staged rectification return; closes valid reviewed cases, holds old-process trays open, and settles routing at full coverage. |
| `GET /api/v1/shift/alarms` | Keyset-paginated per-tray alarm cases with open/closed summary (streaming iterator available in the service). |
| `GET /api/v1/shift/closures` | Keyset-paginated append-only traceable closure ledger (销案账). |
| `POST /api/v1/shift/handovers/{id}/finalize` | Re-evaluates coverage/process routing and settles a handover. |

The shift routes are additionally reachable under `/api/v1/handover`, `/api/v1/dryer/shift`, `/api/v1/closure`, and related singular/`ledger` aliases.

## Shift Handover Closure Workflow

The narrative failure mode is closed end-to-end:

1. A large scorched lot trips the guard ratio and the commit returns `422`. The system opens a `shift_handovers` row and writes one `alarm_cases` row (plus a legacy `scorch_holds` row) per tray alarm — rejection never drops evidence, and the batch is **not** permanently locked.
2. Rectification results are uploaded in staged returns with a client `return_id`. A retry of the same return with the same digest is `idempotent_replay`; the `UNIQUE(return_id, tray_key)` constraint plus one atomic transaction guarantee no duplicate 销案.
3. While coverage is partial, absent (unreviewed) trays and items reviewed under a stale/old `profile_rev` keep their cases `open`; each touch still appends a ledger event for audit.
4. Once every case is adjudicated under the current valid process, the qualified trays are reduced and committed into the master ledger (`dryer_revisions` + `tray_batches`), all open alarms reach zero, and legacy holds are closed.
5. The system chooses the settlement record from coverage and process validity: same-process full coverage settles on the original 交班 (`reuse_original_handover`); a dedicated re-bake run or a valid changed process creates a linked `record_kind='rebake'` 复烘记录 (`create_rebake_record`) with transfer entries in the closure account.
6. Alarm and closure queries use keyset pagination (`case_id > cursor`, `LIMIT`) and a streaming generator, so query peak memory stays flat as historical alarm volume grows (verified by `shift-memory-probe` and `tests/test_shift_handover.py`).

Run the scripted walkthrough and memory probe:

```bash
PYTHONPATH=src python3 -m cocoon_dryer_batch.cli shift-demo
PYTHONPATH=src python3 -m cocoon_dryer_batch.cli shift-memory-probe --sizes 1000,10000,100000
```

## Phase-2 Extension Roadmap

- **Multi-Room Sharded Ledger Federation**: Extend `silk_ckpt_store` to replicate revision snapshots across multiple drying rooms with per-room clock skew bounds.
- **Adaptive Stage Target Schedules**: Support piecewise wet-bulb and airflow setpoint curves across pre-drying, main dehydration, and conditioning stages inside `airflow_step_acc`.
- **Streaming Telemetry Export**: Add newline-delimited JSON audit streaming from `drying_audit_probe` for long-running factory shift reconciliation.

## Optional Docker Deployment

To run the service in a container mapped to host port `18427`:

```bash
docker compose up -d --build
```

Verify the container health endpoint at `http://127.0.0.1:18427/healthz`, and stop the stack when finished:

```bash
docker compose down
```
