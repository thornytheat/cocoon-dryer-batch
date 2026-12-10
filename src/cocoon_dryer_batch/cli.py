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
from .shift_handover.service import ShiftHandoverService
from .silk_ckpt_store.service import SilkCkptStore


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


def _shift_demo_samples() -> tuple[list[Any], list[Any]]:
    """Build (reuse-scenario samples, rebake-scenario samples) with scorch alarms."""
    from .scorch_drift_guard.contracts import ScorchGuardPolicy
    from .tray_lot_ingest.contracts import TraySample

    def tray(lot: str, tier: int, index: int, wb: float, prof: int) -> TraySample:
        return TraySample(
            lot_id=lot, tier_id=tier, tray_index=index, stage_ts=1200,
            wet_bulb_c=wb, mass_loss_g=round(18.0 + tier * 0.5, 3),
            airflow_mps=round(1.85 - tier * 0.04, 3), weight_kg=4.0, profile_rev=prof,
        )

    reuse_samples = [
        tray("SHIFT-A", 1, 1, 99.0, 2), tray("SHIFT-A", 1, 2, 101.0, 2),
        tray("SHIFT-A", 2, 1, 103.0, 2), tray("SHIFT-A", 2, 2, 105.0, 2),
        tray("SHIFT-A", 3, 1, 70.0, 1), tray("SHIFT-A", 3, 2, 71.0, 1),
        tray("SHIFT-A", 1, 9, 62.0, 2), tray("SHIFT-A", 2, 9, 63.0, 2),
    ]
    rebake_samples = [
        tray("SHIFT-B", 1, 1, 99.5, 2), tray("SHIFT-B", 1, 2, 100.2, 2),
        tray("SHIFT-B", 2, 1, 101.0, 2), tray("SHIFT-B", 2, 2, 62.0, 2),
    ]
    return reuse_samples, rebake_samples


def run_shift_demo() -> dict[str, Any]:
    """Walk the full 交班销案账 scenario: evidence preservation, staged returns,
    retry idempotency, old-process hold, reuse vs separate re-bake routing,
    master-ledger admission, and memory-bounded paging."""
    from .scorch_drift_guard.contracts import ScorchGuardPolicy

    reuse_samples, rebake_samples = _shift_demo_samples()
    pipeline = CocoonDryerPipeline(
        db_path=":memory:", guard_policy=ScorchGuardPolicy(expected_profile_rev=2),
    )
    try:
        # ---- Scenario A: same-process rectification settles on the original handover
        halt_a = pipeline.commit_tray_lot(
            batch_key="shift-demo-a", samples=reuse_samples, cutoff_ts=3600,
            expected_revision=0, operator="值班员甲", shift_key="SHIFT-DEMO-A",
        )
        hid_a = halt_a["handover_id"]
        return_a1 = pipeline.submit_shift_return({
            "return_id": "SHIFT-A-RET-1", "handover_id": hid_a, "reviewer": "复核员乙",
            "profile_rev": 2,
            "items": [
                {"lot_id": "SHIFT-A", "tier_id": 1, "tray_index": 1, "verdict": "qualified", "profile_rev": 2},
                {"lot_id": "SHIFT-A", "tier_id": 1, "tray_index": 2, "verdict": "合格", "profile_rev": 2},
                # Old-process (profile_rev=1) review must not close the stale tray.
                {"lot_id": "SHIFT-A", "tier_id": 3, "tray_index": 1, "verdict": "qualified", "profile_rev": 1},
            ],
        })
        replay_a1 = pipeline.submit_shift_return(dict(
            {"return_id": "SHIFT-A-RET-1", "handover_id": hid_a, "reviewer": "复核员乙",
             "profile_rev": 2,
             "items": [
                 {"lot_id": "SHIFT-A", "tier_id": 1, "tray_index": 1, "verdict": "qualified", "profile_rev": 2},
                 {"lot_id": "SHIFT-A", "tier_id": 1, "tray_index": 2, "verdict": "合格", "profile_rev": 2},
                 {"lot_id": "SHIFT-A", "tier_id": 3, "tray_index": 1, "verdict": "qualified", "profile_rev": 1},
             ]},
        ))
        closure_count_after_retry = pipeline.query_shift_closures(handover_id=hid_a, limit=1000)["total"]
        return_a2 = pipeline.submit_shift_return({
            "return_id": "SHIFT-A-RET-2", "handover_id": hid_a, "reviewer": "复核员乙",
            "items": [
                {"lot_id": "SHIFT-A", "tier_id": 2, "tray_index": 1, "verdict": "qualified"},
                {"lot_id": "SHIFT-A", "tier_id": 2, "tray_index": 2, "verdict": "qualified"},
                {"lot_id": "SHIFT-A", "tier_id": 3, "tray_index": 1, "verdict": "qualified", "profile_rev": 2},
                {"lot_id": "SHIFT-A", "tier_id": 3, "tray_index": 2, "verdict": "qualified", "profile_rev": 2},
            ],
        })
        page_a = pipeline.query_shift_alarms(handover_id=hid_a, limit=3)
        streamed_a = len(list(pipeline.stream_shift_alarms(handover_id=hid_a, batch_size=2)))

        # ---- Scenario B: dedicated re-bake run creates a linked record
        halt_b = pipeline.commit_tray_lot(
            batch_key="shift-demo-b", samples=rebake_samples, cutoff_ts=3600,
            expected_revision=return_a2["master_ledger"]["revision"] if return_a2.get("master_ledger") else 0,
            operator="值班员甲", shift_key="SHIFT-DEMO-B",
        )
        hid_b = halt_b["handover_id"]
        return_b = pipeline.submit_shift_return({
            "return_id": "SHIFT-B-RET-1", "handover_id": hid_b, "reviewer": "复烘班长丙",
            "rebake_batch_key": "shift-demo-b-rebake-run",
            "rebake_handover_id": "HO-SHIFT-DEMO-B-REBAKE",
            "items": [
                {"lot_id": "SHIFT-B", "tier_id": 1, "tray_index": 1, "verdict": "qualified"},
                {"lot_id": "SHIFT-B", "tier_id": 1, "tray_index": 2, "verdict": "qualified"},
                {"lot_id": "SHIFT-B", "tier_id": 2, "tray_index": 1, "verdict": "qualified"},
            ],
        })
        child_b = pipeline.get_shift_handover("HO-SHIFT-DEMO-B-REBAKE")
        closures_b = pipeline.query_shift_closures(handover_id=hid_b, limit=1000)

        memory = pipeline.shift_handover.run_alarm_memory_probe(sizes=(300, 3000), page_size=100)

        checks = {
            "halt_preserved_all_alarms_a": halt_a["alarm_case_count"] == 6,
            "partial_return_kept_unreviewed_and_old_process_open": (
                return_a1["open_alarm_count"] == 4 and return_a1["invalid_count"] == 1
            ),
            "same_return_retry_did_not_duplicate_closures": (
                replay_a1["status"] == "idempotent_replay"
                and replay_a1["appended_closures"] == 0
                and closure_count_after_retry == 3
            ),
            "full_review_cleared_alarms_and_admitted_qualified": (
                return_a2["open_alarm_count"] == 0
                and return_a2["routing_decision"] == "reuse_original_handover"
                and bool(return_a2.get("master_ledger"))
            ),
            "paged_and_streamed_alarm_queries_complete": (
                len(page_a["items"]) == 3 and page_a["total"] == 6 and streamed_a == 6
            ),
            "rebake_route_created_separate_record": (
                return_b["routing_decision"] == "create_rebake_record"
                and child_b is not None and child_b["record_kind"] == "rebake"
                and child_b["parent_handover_id"] == hid_b
                and sum(1 for e in closures_b["items"] if e["action"] == "transfer_to_rebake") == 3
            ),
            "alarm_query_memory_bounded": memory.bounded_ok,
        }
        return {
            "command": "shift-demo",
            "checks": checks,
            "all_passed": all(checks.values()),
            "scenario_reuse_original": {
                "halt": {"status": halt_a["status"], "handover_id": hid_a,
                         "alarm_case_count": halt_a["alarm_case_count"]},
                "first_return": {
                    "status": return_a1["status"], "qualified": return_a1["qualified_count"],
                    "invalid_process": return_a1["invalid_count"],
                    "open_alarm_count": return_a1["open_alarm_count"],
                    "routing_decision": return_a1["routing_decision"],
                },
                "retry": {"status": replay_a1["status"], "replayed": replay_a1["replayed"]},
                "completing_return": {
                    "status": return_a2["status"],
                    "open_alarm_count": return_a2["open_alarm_count"],
                    "routing_decision": return_a2["routing_decision"],
                    "handover_status": return_a2["handover_status"],
                    "master_ledger": return_a2["master_ledger"],
                    "summary": pipeline.shift_alarm_summary(hid_a),
                },
                "alarm_page": {"returned": len(page_a["items"]), "total": page_a["total"],
                               "next_cursor": page_a["next_cursor"]},
            },
            "scenario_separate_rebake": {
                "halt": {"status": halt_b["status"], "handover_id": hid_b,
                         "alarm_case_count": halt_b["alarm_case_count"]},
                "return": {
                    "status": return_b["status"],
                    "routing_decision": return_b["routing_decision"],
                    "handover_status": return_b["handover_status"],
                    "rebake_handover_id": return_b["rebake_handover_id"],
                    "master_ledger": return_b["master_ledger"],
                },
                "rebake_record": child_b,
                "closure_actions": _count_actions(closures_b["items"]),
            },
            "alarm_memory_probe": memory.to_dict(),
        }
    finally:
        pipeline.close()


def _count_actions(entries: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for entry in entries:
        action = str(entry.get("action"))
        counts[action] = counts.get(action, 0) + 1
    return counts


def run_shift_memory_probe(sizes: Sequence[int] = (1_000, 10_000, 100_000), page_size: int = 500) -> dict[str, Any]:
    """Seed growing alarm histories and measure streaming query peak memory."""
    service = ShiftHandoverService(store=SilkCkptStore(db_path=":memory:"))
    try:
        report = service.run_alarm_memory_probe(sizes=sizes, page_size=page_size)
        payload = report.to_dict()
        payload["command"] = "shift-memory-probe"
        return payload
    finally:
        service.store.close()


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

    shift_demo_p = sub.add_parser(
        "shift-demo", aliases=["handover-demo", "closure-demo", "shift-ledger-demo"],
        help="Walk the shift handover traceable closure ledger scenario",
    )
    shift_demo_p.set_defaults(func="shift-demo")

    mem_p = sub.add_parser(
        "shift-memory-probe", aliases=["alarm-memory-probe", "shift-mem-probe"],
        help="Measure paged alarm-query peak memory across growing history",
    )
    mem_p.add_argument("--sizes", type=str, default="1000,10000,100000",
                       help="Comma-separated alarm-history sizes to probe")
    mem_p.add_argument("--page-size", type=int, default=500, help="Keyset page size")
    mem_p.set_defaults(func="shift-memory-probe")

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
    if args.command in ("shift-demo", "handover-demo", "closure-demo", "shift-ledger-demo"):
        print(json.dumps(run_shift_demo(), indent=2, sort_keys=True))
        return 0
    if args.command in ("shift-memory-probe", "alarm-memory-probe", "shift-mem-probe"):
        sizes = tuple(int(part) for part in str(args.sizes).split(",") if part.strip())
        print(json.dumps(run_shift_memory_probe(sizes=sizes, page_size=args.page_size),
                         indent=2, sort_keys=True))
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
