"""Command line entry point for scenario, benchmark and report validation."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .performance import benchmark_all
from .scenario import run_scenario
from .validator import validate_report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m idempotency_window.cli",
        description="Cross-region idempotency window validator",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    scenario_parser = subparsers.add_parser("scenario", help="run deterministic incident scenario")
    scenario_parser.add_argument(
        "--output",
        default="artifacts/idempotency-window-report.json",
        help="JSON report output path",
    )
    scenario_parser.add_argument("--iterations", type=int, default=4_000)
    scenario_parser.add_argument(
        "--no-performance", action="store_true", help="skip performance benchmarks"
    )

    benchmark_parser = subparsers.add_parser("benchmark", help="run local performance benchmarks")
    benchmark_parser.add_argument("--iterations", type=int, default=4_000)
    benchmark_parser.add_argument("--output", default=None)

    validate_parser = subparsers.add_parser("validate", help="validate a JSON report")
    validate_parser.add_argument("report", help="path to scenario report JSON")

    return parser


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "scenario":
        report = run_scenario(
            include_performance=not args.no_performance,
            benchmark_iterations=args.iterations,
        )
        result = validate_report(report)
        report["validation"] = result.to_dict()
        output = Path(args.output)
        _write_json(output, report)

        print(f"scenario report: {output}")
        print(f"validation: {'PASS' if result.passed else 'FAIL'}")
        print(f"checks: {sum(result.checks.values())}/{len(result.checks)} passed")
        for issue in result.issues:
            print(f"  [{issue.severity}] {issue.code}: {issue.message}")
        correct = report["correct_run"]
        performance = report.get("performance", {})
        if performance:
            throughput = performance["throughput"]
            dedup = performance["dedup_query"]
            print(
                "throughput ratio: "
                f"{throughput['throughput_ratio']:.4f} (target >= 0.85)"
            )
            print(
                "dedup P99 overhead: "
                f"{dedup['p99_overhead_percent']:.3f}% (target <= 10%)"
            )
        print(
            "recovery wall ms: "
            f"{correct['crash_recovery']['restart_recovery_wall_ms']:.3f}"
        )
        print(
            "peak memory bytes: "
            f"{correct['memory']['total_bytes']} / {correct['memory']['limits']['max_state_bytes']}"
        )
        return 0 if result.passed else 1

    if args.command == "benchmark":
        metrics = benchmark_all(iterations=args.iterations)
        text = json.dumps(metrics, ensure_ascii=False, indent=2)
        if args.output:
            _write_json(Path(args.output), metrics)
            print(f"benchmark report: {args.output}")
        print(text)
        return 0

    if args.command == "validate":
        report_path = Path(args.report)
        report = json.loads(report_path.read_text(encoding="utf-8"))
        result = validate_report(report)
        print(f"validation: {'PASS' if result.passed else 'FAIL'}")
        for issue in result.issues:
            print(f"  [{issue.severity}] {issue.code}: {issue.message}")
        return 0 if result.passed else 1

    return 2


if __name__ == "__main__":
    sys.exit(main())
