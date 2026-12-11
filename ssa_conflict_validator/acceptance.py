"""Acceptance gate aggregation and JSON report generation."""

from __future__ import annotations

import json
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import __version__
from .config import ValidatorConfig
from .scenarios import (
    run_concurrency_check,
    run_memory_pressure,
    run_naive_incident,
    run_performance_benchmark,
    run_safe_incident,
)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _compact(value: Any, limit: int = 4000) -> Any:
    text = json.dumps(value, ensure_ascii=False, default=str)
    if len(text) <= limit:
        return value
    return {"truncated": True, "length": len(text), "preview": text[:limit]}


def run_acceptance(
    artifacts_dir: str | Path = "artifacts",
    config: ValidatorConfig | None = None,
    *,
    write_files: bool = True,
) -> dict[str, Any]:
    gates: list[dict[str, Any]] = []
    scenario_reports: dict[str, Any] = {}

    def add_gate(name: str, passed: bool, detail: Any = None, metrics: dict[str, Any] | None = None) -> None:
        gates.append(
            {
                "name": name,
                "passed": bool(passed),
                "detail": detail,
                "metrics": metrics or {},
            }
        )

    def run_gate_group(name: str, runner: Any, *, expected_ok: bool = True) -> dict[str, Any] | None:
        try:
            result = runner()
        except Exception as exc:  # noqa: BLE001 - acceptance must report every failure
            add_gate(
                name,
                False,
                {"error": str(exc), "traceback": traceback.format_exc()},
            )
            return None
        scenario_reports[name] = result
        actual_ok = bool(result.get("ok", expected_ok))
        passed = actual_ok if expected_ok else not actual_ok
        add_gate(name, passed, {"summary": _compact(result)})
        return result

    add_gate("package-version", True, {"version": __version__})

    safe = run_gate_group("canonical-safe-incident", lambda: run_safe_incident(config))
    if safe is not None:
        for check in safe.get("checks", []):
            add_gate(f"safe/{check['name']}", check["passed"], check.get("detail"))
        metrics = safe.get("metrics", {})
        add_gate(
            "safe/zero-policy-violations",
            metrics.get("resurrected_fields", 0) == 0
            and metrics.get("stale_rollbacks", 0) == 0
            and metrics.get("duplicate_owners", 0) == 0
            and metrics.get("unowned_fields", 0) == 0
            and metrics.get("unaffected_resources_changed", 0) == 0
            and metrics.get("final_audit_ok") is True,
            metrics,
        )
        add_gate(
            "safe/conflict-and-fencing-observability",
            metrics.get("unforced_conflicts", 0) >= 1
            and metrics.get("stale_rejections_before_delete", 0) >= 3
            and metrics.get("deleted_rejections", 0) >= 5
            and metrics.get("forced_transfers", 0) >= 1,
            metrics,
        )

    naive = run_gate_group("naive-failure-reproduction", run_naive_incident, expected_ok=False)
    if naive is not None:
        naive_metrics = naive.get("metrics", {})
        add_gate(
            "naive/reproduces-required-failure-modes",
            naive_metrics.get("alternating_overwrites", 0) >= 2
            and naive_metrics.get("stale_rollbacks", 0) >= 1
            and naive_metrics.get("resurrections", 0) >= 2
            and naive_metrics.get("unowned_after_restart", 0) >= 1
            and naive.get("conflict_errors", 0) == 0,
            naive_metrics,
        )

    concurrency = run_gate_group("concurrent-writer-invariants", lambda: run_concurrency_check(config))
    if concurrency is not None:
        add_gate(
            "concurrency/accepted-state-matches-last-owner",
            concurrency.get("ok") is True,
            {
                "accepted": concurrency.get("accepted"),
                "rejected": concurrency.get("rejected"),
                "conflicts": concurrency.get("conflicts"),
                "last_accepted_manager": concurrency.get("last_accepted_manager"),
                "owner": concurrency.get("owner"),
            },
        )

    memory = run_gate_group("bounded-memory-pressure", run_memory_pressure)
    if memory is not None:
        for check in memory.get("checks", []):
            add_gate(f"memory/{check['name']}", check["passed"], check.get("detail"))

    performance = run_gate_group(
        "patch-throughput-80-percent-baseline", lambda: run_performance_benchmark(config)
    )
    if performance is not None:
        add_gate(
            "performance/ratio-at-least-0.80",
            performance.get("ok") is True
            and float(performance.get("best_paired_ratio", performance.get("ratio", 0)))
            >= float(performance.get("minimum_ratio", 0.8)),
            performance,
        )

    passed = sum(1 for gate in gates if gate["passed"])
    failed = len(gates) - passed
    verdict = "PASS" if failed == 0 else "FAIL"
    summary = {
        "validator": "kubernetes-server-side-apply-conflict-validator",
        "version": __version__,
        "generated_at_utc": _now(),
        "verdict": verdict,
        "summary": {
            "total_gates": len(gates),
            "passed_gates": passed,
            "failed_gates": failed,
            "safe_checks": len(safe.get("checks", [])) if safe else 0,
            "naive_violations": naive.get("violation_count") if naive else None,
            "concurrency_accepted": concurrency.get("accepted") if concurrency else None,
            "concurrency_rejected": concurrency.get("rejected") if concurrency else None,
            "throughput_ratio": performance.get("ratio") if performance else None,
            "throughput_best_paired_ratio": performance.get("best_paired_ratio") if performance else None,
        },
        "failed_gates": [gate["name"] for gate in gates if not gate["passed"]],
        "report_path": str(Path(artifacts_dir) / "ssa-conflict-report.json") if write_files else None,
    }
    report = {
        **summary,
        "gates": gates,
        "scenarios": scenario_reports,
    }
    if write_files:
        directory = Path(artifacts_dir)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "ssa-conflict-report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        (directory / "acceptance-summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
    return summary
