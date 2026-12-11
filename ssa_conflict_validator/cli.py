"""Command line entry point for scenarios and acceptance."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .acceptance import run_acceptance
from .config import ValidatorConfig
from .scenarios import (
    run_concurrency_check,
    run_memory_pressure,
    run_naive_incident,
    run_performance_benchmark,
    run_safe_incident,
)


def _print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def _validate_trace(path: str) -> int:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, list):
        events = data
    elif isinstance(data, dict):
        events = data.get("events", [])
    else:
        print("trace must be a JSON object with events or a JSON array", file=sys.stderr)
        return 2
    severe_codes = {
        "ALTERNATING_LIST_OVERWRITE",
        "STALE_APPLY_ROLLBACK",
        "MANAGED_FIELDS_RESURRECTED",
        "DELETE_RETAINED_MANAGED_FIELDS",
        "UNOWNED_FIELD_AFTER_RESTART",
        "OWNER_CONFLICT_UNHANDLED",
        "STALE_RV_SUCCESS",
    }
    findings: list[dict[str, Any]] = []
    for event in events:
        if not isinstance(event, dict):
            continue
        code = event.get("code") or event.get("type")
        if code in severe_codes or event.get("severity") == "error":
            findings.append(event)
    result = {"ok": not findings, "finding_count": len(findings), "findings": findings[:100]}
    _print_json(result)
    return 0 if result["ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ssa-conflict-validator",
        description="Deterministic Kubernetes SSA conflict, fencing and bounded-state validator.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run all gates and write JSON reports")
    acceptance.add_argument("--artifacts-dir", default="artifacts", help="report directory")

    run = subparsers.add_parser("run", help="run one deterministic scenario")
    run.add_argument(
        "--scenario",
        required=True,
        choices=["canonical", "naive", "pressure", "concurrency", "benchmark", "all"],
    )

    benchmark = subparsers.add_parser("benchmark", help="run patch throughput benchmark")
    benchmark.add_argument("--patches", type=int, default=4000)
    benchmark.add_argument("--objects", type=int, default=256)

    validate = subparsers.add_parser("validate-trace", help="audit an exported event trace")
    validate.add_argument("path")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "acceptance":
        summary = run_acceptance(args.artifacts_dir)
        _print_json(summary)
        return 0 if summary["verdict"] == "PASS" else 1
    if args.command == "benchmark":
        config = ValidatorConfig(benchmark_patches=args.patches, benchmark_objects=args.objects)
        _print_json(run_performance_benchmark(config))
        return 0
    if args.command == "validate-trace":
        return _validate_trace(args.path)
    if args.command == "run":
        if args.scenario == "canonical":
            result = run_safe_incident()
        elif args.scenario == "naive":
            result = run_naive_incident()
        elif args.scenario == "pressure":
            result = run_memory_pressure()
        elif args.scenario == "concurrency":
            result = run_concurrency_check()
        elif args.scenario == "benchmark":
            result = run_performance_benchmark()
        else:
            from .scenarios import run_all_scenarios

            result = run_all_scenarios()
        _print_json(result)
        return 0
    parser.error("unknown command")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
