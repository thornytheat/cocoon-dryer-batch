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

The package under `src/cocoon_dryer_batch/` is organized into seven strictly acyclic domain subpackages plus the top-level orchestration (`pipeline.py`), HTTP API (`http_api.py`), and CLI (`cli.py`):

| Subpackage | Responsibility |
| --- | --- |
| `tray_lot_ingest` | Causal drying-stage cutoff filtering, empty-tray/padding/sentinel mask exclusion, and canonical tier-tray ordering. |
| `moisture_curve_norm` | Offset-shifted centered standardization for wet-bulb humidity, tray mass loss, and bed airflow; zero-spread and empty-tier guards; overflow-safe extreme-heat confidence weighting. |
| `oven_zone_reduce` | Exact `fractions.Fraction`-backed quantized zone-tree aggregation across drying tiers guaranteeing identical results across single-tray, micro-batch, full-batch, shuffled, multi-zone, and padded topologies as well as exact late-tray retraction. |
| `airflow_step_acc` | Micro-batch drying-curve weight accumulation with L2 gradient norm clipping, stage-wise learning-rate decay, and revision fencing. |
| `scorch_drift_guard` | Scorched-tray hotspot attenuation and quarantine gating, numerically safe extreme risk normalization, and stale drying-profile rejection. |
| `silk_ckpt_store` | SQLite WAL ledger (`dryer_revisions`, `tray_batches`, `scorch_holds`) with `BEGIN IMMEDIATE` optimistic locking, idempotent batch commits, late-tray retraction, and rollback isolating stale accumulators. |
| `drying_audit_probe` | Multi-topology parity verification and `tracemalloc`-based linear memory baseline checks. |

Detailed architecture decisions and data/API contracts are documented in [docs/DESIGN.md](docs/DESIGN.md) and [docs/SPEC.md](docs/SPEC.md).

## HTTP API

| Method & Path | Purpose |
| --- | --- |
| `GET /healthz` | Liveness check returning service status and active head revision. |
| `GET /routes` | Lists all registered HTTP routes and methods. |
| `POST /api/v1/dryer/commit` | Ingests, normalizes, guards, reduces, and commits a tray lot under optimistic revision locking. |
| `GET /api/v1/dryer/revisions` | Returns active revision history, current weights, and recorded scorch holds. |
| `POST /api/v1/dryer/rollback` | Rolls back the ledger to a target revision and clears pending micro-batch accumulators. |
| `POST /api/v1/dryer/retract` | Applies exact quantized retraction for a previously committed late tray lot. |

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
