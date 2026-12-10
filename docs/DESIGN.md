# Design Overview: Cocoon Dryer Batch Alignment

## 1. Problem Context

Constant-temperature silkworm cocoon drying rooms operate across stacked drying tiers (zones) where tray sensor frames arrive asynchronously, out of order, padded with idle slots, or split across arbitrary micro-batch sizes. Small floating-point drift from summation ordering, leaked future stage timestamps, padded empty trays, or stale micro-batch accumulators after a rollback causes drying-curve weight models to diverge across replays.

`cocoon_dryer_batch` enforces exact batch-size, ordering, partitioning, and padding invariance across the entire ingestion-to-checkpoint pipeline using only Python 3.11 standard library primitives.

## 2. Acyclic Module Dependency Graph

```text
tray_lot_ingest
    ├──> moisture_curve_norm
    │        ├──> oven_zone_reduce ──> airflow_step_acc ──┐
    │        └──> scorch_drift_guard ─────────────────────┼──> silk_ckpt_store
    └─────────────────────────────────────────────────────┘            ▲
                                                                         │
                            shift_handover (交班销案账) ─────────────────┘
                                   │  (reuses ingest/norm/reduce/acc)
                                   └──────────────> drying_audit_probe
```

`shift_handover` orchestrates the 交班销案账 workflow over `silk_ckpt_store` and reuses the deterministic reduce/accumulator services for master-ledger admission; it never imports `pipeline` or `http_api`, so the graph stays acyclic. Cross-package imports strictly use public facades (`__init__.py`, `contracts.py`, or `service.py`) and never form cycles.

## 3. Core Numerical & State Invariants

1. **Causal Stage Isolation**: `tray_lot_ingest` strictly rejects sensor frames whose `stage_ts` exceeds the batch window `cutoff_ts` or precedes `min_stage_ts`, preventing future drying stages from leaking backward into active statistics.
2. **Zero-Contribution Masking**: Padding slots (`is_padding=True`), faulty sensors (`sensor_ok=False`), non-positive weights, sentinel readings, and non-finite values are stripped prior to statistical computation and excluded from canonical SHA-256 digests.
3. **Cancellation-Safe Centered Moments**: `moisture_curve_norm` anchors each channel at its order-invariant minimum value and evaluates centered moments in exact rational arithmetic before projecting to floats. Constant channels and empty tiers are explicitly flagged as degenerate without division-by-zero errors.
4. **Overflow-Safe Extreme Weighting & Risk Scoring**: Exponential thermal confidence weights in `moisture_curve_norm` and hotspot risk scores in `scorch_drift_guard` shift logits by the batch maximum and clamp lower exponents to avoid floating-point overflow or underflow under extreme scorch temperatures.
5. **Exact Rational Zone-Tree Reduction**: `oven_zone_reduce` quantizes each metric to fixed-point `fractions.Fraction` values (default scale `1_000_000`), turning tier-zone aggregation into an exact commutative monoid. Pairwise tree merges produce bit-for-bit identical digests regardless of batch size, arrival permutation, or shard layout, and late-tray retraction performs exact rational subtraction with zero residual drift.
6. **Revision-Fenced Micro-Batch Accumulation**: `airflow_step_acc` tracks quantized gradient numerators and total mass across micro-batches, applies L2 norm clipping and stage-wise learning-rate decay on flush, and rejects stale revisions.
7. **Transactional Checkpoint Ledger & Rollback Isolation**: `silk_ckpt_store` persists `dryer_revisions`, `tray_batches`, and `scorch_holds` in SQLite WAL mode. All writes acquire `BEGIN IMMEDIATE` locks, enforce idempotent `batch_key` deduplication, check optimistic `expected_revision`, and zero out stale pending accumulators upon rollback.
8. **No-Evidence-Loss Rejection & Exactly-Once Closure**: A guard-halted lot opens a `shift_handovers` and persists one `alarm_cases`/`scorch_holds` row per rejected tray inside the same ledger; the 422 path never returns an evidence-free failure. Staged returns are keyed by `return_id` with a normalized payload digest and a `UNIQUE(return_id, tray_key)` constraint; replay returns the original receipt and appends nothing, while a key collision with a different digest conflicts. All event rows, case transitions, handover counters, routing, master admission, and re-bake creation for one return commit in a single `BEGIN IMMEDIATE` transaction.
9. **Coverage/Process Routing and Bounded Queries**: Cases close only on a valid-current-process verdict; absent (unreviewed) trays and stale-`profile_rev` returns remain `open`. Settlement fires only when `open_count = 0`; the pure `decide_routing` policy chooses `reuse_original_handover` for same-process full coverage (qualified trays admitted under the original handover's rectify batch) or `create_rebake_record` for a declared re-bake run / valid changed process (linked `rebake` handover plus `transfer_to_rebake` events). Alarm and closure reads are keyset-paginated (`case_id`/`closure_id > cursor`, bounded `LIMIT`) with a streaming generator, so query peak memory is one page and does not scale with historical alarm volume.

## 4. Phase-2 Extension Points

- **Multi-Chamber Consensus Checkpoints**: Extend the SQLite ledger schema with a `chamber_id` partition key to coordinate revisions across adjacent drying chambers.
- **Custom Quantization Precision Profiles**: Allow per-sensor quantization denominators in `ReductionScaleConfig` when integrating high-resolution load cells alongside coarse hygrometers.
- **Automated Scorch Hold Release Workflow**: The `shift_handover` 销案账 now provides the operator inspection/return path that closes quarantined trays after manual moisture verification, with staged idempotent returns and coverage-based routing; future work can add signed operator attestations and direct moisture-probe integration to return items.
