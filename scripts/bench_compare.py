#!/usr/bin/env python3
"""Compare Criterion benchmark estimates against a saved baseline and emit Markdown."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

REGRESSION_THRESHOLD_PCT = 10.0
IMPROVEMENT_THRESHOLD_PCT = -5.0


def load_estimates(criterion_dir: Path, baseline_name: str) -> dict[str, float]:
    results: dict[str, float] = {}
    if not criterion_dir.exists():
        return results

    for est_file in sorted(criterion_dir.glob(f"*/*/{baseline_name}/estimates.json")):
        bench_name = f"{est_file.parents[2].name}/{est_file.parents[1].name}"
        with est_file.open("r", encoding="utf-8") as f:
            data = json.load(f)
        mean_ns = data.get("mean", {}).get("point_estimate")
        if isinstance(mean_ns, (int, float)):
            results[bench_name] = float(mean_ns)
    return results


def format_duration(ns: float) -> str:
    if ns >= 1e9:
        return f"{ns / 1e9:.2f} s"
    if ns >= 1e6:
        return f"{ns / 1e6:.2f} ms"
    if ns >= 1e3:
        return f"{ns / 1e3:.2f} us"
    return f"{ns:.0f} ns"


def main() -> int:
    parser = argparse.ArgumentParser(description="Compare Criterion benchmark baselines.")
    parser.add_argument("--criterion-dir", type=Path, default=Path("target/criterion"))
    parser.add_argument("--baseline", default="base")
    parser.add_argument("--current", default="new")
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()

    baseline = load_estimates(args.criterion_dir, args.baseline)
    current = load_estimates(args.criterion_dir, args.current)

    lines = [
        "### Benchmark Comparison",
        "",
        "| Benchmark | Baseline | Current | Delta | Status |",
        "| :--- | ---: | ---: | ---: | :---: |",
    ]

    for name in sorted(current.keys()):
        cur_ns = current[name]
        base_ns = baseline.get(name)
        if base_ns is None or base_ns == 0:
            lines.append(
                f"| `{name}` | — | {format_duration(cur_ns)} | new | 🆕 |"
            )
            continue

        delta_pct = ((cur_ns - base_ns) / base_ns) * 100.0
        if delta_pct > REGRESSION_THRESHOLD_PCT:
            status = "🔴 Regression"
        elif delta_pct < IMPROVEMENT_THRESHOLD_PCT:
            status = "🟢 Improved"
        else:
            status = "✅ OK"

        lines.append(
            f"| `{name}` | {format_duration(base_ns)} | {format_duration(cur_ns)} | {delta_pct:+.1f}% | {status} |"
        )

    if len(lines) == 4:
        lines.append("| *(no benchmarks found)* | — | — | — | — |")

    report = "\n".join(lines) + "\n"
    if args.output:
        args.output.write_text(report, encoding="utf-8")
    else:
        print(report)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
