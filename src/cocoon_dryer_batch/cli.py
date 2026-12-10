"""Command-line interface for demo, benchmark, fault-replay, and HTTP server."""

from __future__ import annotations

import argparse
import json
import time
import tracemalloc
from pathlib import Path
from typing import Any, Sequence

from .drying_audit_probe.service import (
    DryingAuditProbeService,
    generate_synthetic_drying_lot,
)
from .http_api import create_http_server
from .pipeline import CocoonDryerPipeline


def _load_sample_payload(filename: str) -> dict[str, Any] | None:
    """Attempt to read a bundled sample JSON file if present next to src/."""
    root = Path(__file__).resolve().parents[2]
    candidate = root / "sample_data" / filename
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))
    return None


def run_demo() -> dict[str, Any]:
    """Execute end-to-end cocoon drying commit, scorch check, retract, and rollback."""
    pipeline = CocoonDryerPipeline(db_path=":memory:")
    try:
        spring_data = _load_sample_payload("spring_cocoon_tier1.json")
        if spring_data is not None:
            lot_a = pipeline.samples_from_dicts(spring_data["samples"])
            cutoff_a = int(spring_data["cutoff_ts"])
            key_a = str(spring_data["batch_key"])
        else:
            lot_a = generate_synthetic_drying_lot(count=12, seed=101)
            cutoff_a = 3600
            key_a = "demo-spring-a"

        commit_a = pipeline.commit_tray_lot(
            batch_key=key_a,
            samples=lot_a,
            cutoff_ts=cutoff_a,
            expected_revision=0,
            micro_batch_size=2,
        )
        replay_a = pipeline.commit_tray_lot(
            batch_key=key_a,
            samples=lot_a,
            cutoff_ts=cutoff_a,
            expected_revision=0,
            micro_batch_size=2,
        )

        autumn_data = _load_sample_payload("autumn_cocoon_tier2.json")
        if autumn_data is not None:
            lot_b = pipeline.samples_from_dicts(autumn_data["samples"])
            cutoff_b = int(autumn_data["cutoff_ts"])
            key_b = str(autumn_data["batch_key"])
        else:
            lot_b = generate_synthetic_drying_lot(count=10, seed=202)
            cutoff_b = 4200
            key_b = "demo-autumn-b"

        commit_b = pipeline.commit_tray_lot(
            batch_key=key_b,
            samples=lot_b,
            cutoff_ts=cutoff_b,
            expected_revision=commit_a["revision"],
            micro_batch_size=2,
        )
        retract_b = pipeline.retract_tray_lot(key_b)
        rollback_res = pipeline.rollback(commit_a["revision"])
        snapshot = pipeline.get_revisions_snapshot()

        return {
            "command": "demo",
            "commit_a": commit_a,
            "idempotent_replay_a": replay_a["status"],
            "commit_b": commit_b,
            "retract_b": retract_b,
            "rollback": rollback_res,
            "head_revision": snapshot["head_revision"],
            "scorch_holds_count": len(snapshot["scorch_holds"]),
        }
    finally:
        pipeline.close()


def run_bench(items: int = 480, batches: int = 8) -> dict[str, Any]:
    """Benchmark micro-batch commit throughput, p95 latency, and peak memory."""
    if items <= 0 or batches <= 0:
        raise ValueError("items and batches must be positive")
    per_batch = max(1, items // batches)
    pipeline = CocoonDryerPipeline(db_path=":memory:")
    latencies_ms: list[float] = []
    processed = 0

    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    tracemalloc.reset_peak()

    t_start = time.perf_counter()
    try:
        for idx in range(batches):
            lot = generate_synthetic_drying_lot(count=per_batch, seed=500 + idx)
            t0 = time.perf_counter()
            res = pipeline.commit_tray_lot(
                batch_key=f"bench-lot-{idx}",
                samples=lot,
                cutoff_ts=3600,
                micro_batch_size=8,
            )
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            processed += int(res["reduction"]["total_active"])
    finally:
        total_sec = max(1e-6, time.perf_counter() - t_start)
        _, peak_bytes = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()
        pipeline.close()

    ordered_lat = sorted(latencies_ms)
    p95_idx = min(len(ordered_lat) - 1, int(0.95 * len(ordered_lat)))
    return {
        "command": "bench",
        "items_requested": items,
        "items_processed": processed,
        "batches": batches,
        "elapsed_ms": round(total_sec * 1000.0, 3),
        "items_per_sec": round(processed / total_sec, 2),
        "p95_ms": round(ordered_lat[p95_idx], 3),
        "peak_memory_kb": round(peak_bytes / 1024.0, 2),
    }


def run_fault_replay() -> dict[str, Any]:
    """Run full topology parity and fault-isolation replay audit."""
    probe = DryingAuditProbeService()
    summary = probe.run_fault_replay()
    payload = summary.to_dict()
    payload["command"] = "fault-replay"
    return payload


def build_parser() -> argparse.ArgumentParser:
    """Construct top-level CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="cocoon_dryer_batch",
        description="Deterministic cocoon drying micro-batch alignment CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run end-to-end diagnostic demonstration")

    bench_p = sub.add_parser("bench", help="Benchmark throughput and peak memory")
    bench_p.add_argument("--items", type=int, default=480, help="Total tray samples")
    bench_p.add_argument("--batches", type=int, default=8, help="Number of lot commits")

    sub.add_parser("fault-replay", help="Verify topology parity and fault isolation")

    serve_p = sub.add_parser("serve", help="Run threaded HTTP JSON API server")
    serve_p.add_argument("--host", type=str, default="0.0.0.0", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8080, help="Bind port")
    serve_p.add_argument("--db-path", type=str, default=":memory:", help="SQLite ledger path")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for python3 -m cocoon_dryer_batch.cli."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        print(json.dumps(run_demo(), indent=2, sort_keys=True))
        return 0
    if args.command == "bench":
        print(json.dumps(run_bench(items=args.items, batches=args.batches), indent=2, sort_keys=True))
        return 0
    if args.command == "fault-replay":
        print(json.dumps(run_fault_replay(), indent=2, sort_keys=True))
        return 0
    if args.command == "serve":
        pipeline = CocoonDryerPipeline(db_path=args.db_path)
        server = create_http_server(host=args.host, port=args.port, pipeline=pipeline)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            pipeline.close()
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
