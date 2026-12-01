#!/usr/bin/env python3
"""Compare Criterion benchmark estimates against a saved baseline and emit Markdown."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

REGRESSION_THRESHOLD_PCT = 10.0
IMPROVEMENT_THRESHOLD_PCT = -5.0


def load_benchmarks(
    criterion_dir: Path, baseline_name: str
) -> dict[str, tuple[float, dict[str, Any] | None]]:
    results: dict[str, tuple[float, dict[str, Any] | None]] = {}
    if not criterion_dir.exists():
        return results

    for est_file in sorted(criterion_dir.glob(f"*/*/{baseline_name}/estimates.json")):
        bench_dir = est_file.parent
        bench_name = f"{est_file.parents[2].name}/{est_file.parents[1].name}"
        with est_file.open("r", encoding="utf-8") as f:
            data = json.load(f)
        mean_ns = data.get("mean", {}).get("point_estimate")
        if not isinstance(mean_ns, (int, float)):
            continue

        throughput: dict[str, Any] | None = None
        bench_meta = bench_dir / "benchmark.json"
        if bench_meta.exists():
            with bench_meta.open("r", encoding="utf-8") as f:
                meta = json.load(f)
            tp = meta.get("throughput")
            if isinstance(tp, dict):
                throughput = tp

        results[bench_name] = (float(mean_ns), throughput)
    return results


def format_duration(ns: float) -> str:
    if ns >= 1e9:
        return f"{ns / 1e9:.2f} s"
    if ns >= 1e6:
        return f"{ns / 1e6:.2f} ms"
    if ns >= 1e3:
        return f"{ns / 1e3:.2f} us"
    return f"{ns:.0f} ns"


def format_throughput(mean_ns: float, throughput: dict[str, Any] | None) -> str:
    if not throughput or mean_ns <= 0:
        return "—"
    secs = mean_ns / 1e9

    if "Bytes" in throughput:
        bps = float(throughput["Bytes"]) / secs
        if bps >= 1024**3:
            return f"{bps / (1024**3):.2f} GiB/s"
        if bps >= 1024**2:
            return f"{bps / (1024**2):.2f} MiB/s"
        if bps >= 1024:
            return f"{bps / 1024:.2f} KiB/s"
        return f"{bps:.0f} B/s"

    if "BytesDecimal" in throughput:
        bps = float(throughput["BytesDecimal"]) / secs
        if bps >= 1e9:
            return f"{bps / 1e9:.2f} GB/s"
        if bps >= 1e6:
            return f"{bps / 1e6:.2f} MB/s"
        if bps >= 1e3:
            return f"{bps / 1e3:.2f} KB/s"
        return f"{bps:.0f} B/s"

    if "Elements" in throughput:
        eps = float(throughput["Elements"]) / secs
        if eps >= 1e6:
            return f"{eps / 1e6:.2f} Melem/s"
        if eps >= 1e3:
            return f"{eps / 1e3:.2f} Kelem/s"
        return f"{eps:.0f} elem/s"

    return "—"


def main() -> int:
    parser = argparse.ArgumentParser(description="Compare Criterion benchmark baselines.")
    parser.add_argument("--criterion-dir", type=Path, default=Path("target/criterion"))
    parser.add_argument("--baseline", default="base")
    parser.add_argument("--current", default="new")
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()

    baseline = load_benchmarks(args.criterion_dir, args.baseline)
    current = load_benchmarks(args.criterion_dir, args.current)

    lines = [
        "### Benchmark Comparison",
        "",
        "| Benchmark | Baseline | Current | Throughput | Delta | Status |",
        "| :--- | ---: | ---: | ---: | ---: | :---: |",
    ]

    for name in sorted(current.keys()):
        cur_ns, cur_tp = current[name]
        tp_str = format_throughput(cur_ns, cur_tp)
        base_entry = baseline.get(name)
        if base_entry is None or base_entry[0] == 0:
            lines.append(
                f"| `{name}` | — | {format_duration(cur_ns)} | {tp_str} | new | 🆕 |"
            )
            continue

        base_ns, _ = base_entry
        delta_pct = ((cur_ns - base_ns) / base_ns) * 100.0
        if delta_pct > REGRESSION_THRESHOLD_PCT:
            status = "🔴 Regression"
        elif delta_pct < IMPROVEMENT_THRESHOLD_PCT:
            status = "🟢 Improved"
        else:
            status = "✅ OK"

        lines.append(
            f"| `{name}` | {format_duration(base_ns)} | {format_duration(cur_ns)} | {tp_str} | {delta_pct:+.1f}% | {status} |"
        )

    if len(lines) == 4:
        lines.append("| *(no benchmarks found)* | — | — | — | — | — |")

    report = "\n".join(lines) + "\n"
    if args.output:
        args.output.write_text(report, encoding="utf-8")
    else:
        print(report)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
