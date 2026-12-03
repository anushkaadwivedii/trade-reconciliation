#!/usr/bin/env python3
"""Collect existing measured outputs without inventing or changing their numbers."""
from pathlib import Path

root = Path(__file__).resolve().parent.parent
fence = chr(96) * 3
baseline = (root / "artifacts/baseline/results.md").read_text()
interrupted = (root / "artifacts/verification/results.md").read_text()
summary = (root / "artifacts/verification/verification.json").read_text()
bench = (root / "BenchmarkDotNet.Artifacts/results/DomainBenchmarks-report-github.md").read_text()
report = (
    "# Measured local results\n\n"
    "These are small local checks. The API, Kafka, PostgreSQL, MongoDB, and the app ran on the same computer. "
    "The interruption and clean runs use separate datasets. These numbers do not establish production throughput.\n\n"
    "## Clean 100-trade run\n\n" + baseline +
    "\n\n## Three forced worker stops\n\n" + interrupted +
    "\n\nThe interruption run includes consumer-group recovery time in the latency samples.\n\n" +
    fence + "json\n" + summary + "\n" + fence +
    "\n\n## Domain microbenchmarks\n\n"
    "Command: dotnet run -c Release --no-build --project bench/TradeReconciliation.Benchmarks -- --filter '*' --job short --warmupCount 1 --iterationCount 3\n\n" +
    bench
)
(root / "docs/results.md").write_text("\n".join(line.rstrip() for line in report.splitlines()) + "\n")
