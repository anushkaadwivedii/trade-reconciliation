# Measured local results

These are small local checks. The API, Kafka, PostgreSQL, MongoDB, and the app ran on the same computer. The interruption and clean runs use separate datasets. These numbers do not establish production throughput.

## Clean 100-trade run

# Reconciliation evaluation

Generated on 2026-12-03T01:51:25.4714240+00:00. Runtime: .NET 10.0.14.
OS: macOS 27.2.1. Architecture: Arm64.
Input: /Users/anushkadwivedi/Desktop/Personal Projects/trade-reconciliation/artifacts/baseline/simulation. Command: evaluate --input /Users/anushkadwivedi/Desktop/Personal Projects/trade-reconciliation/artifacts/baseline/simulation --output /Users/anushkadwivedi/Desktop/Personal Projects/trade-reconciliation/artifacts/baseline/results.md.

| Break type | Expected | Observed | True positives | Precision | Recall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Quantity mismatch | 40 | 40 | 40 | 1.000 | 1.000 |

Latency over 340 stored samples, raw publication to database commit (ms): p50=3710.86, p95=5373.36, p99=5449.39.

Positions match ground truth: True.

Misses: .

False positives: .

The seeded simulator currently injects quantity mismatches followed by corrections. An out-of-order correction can arrive before the mismatched version, so a final-state reconciler may never observe that transient break.


## Three forced worker stops

# Reconciliation evaluation

Generated on 2026-12-03T01:49:50.2780310+00:00. Runtime: .NET 10.0.14.
OS: macOS 27.2.1. Architecture: Arm64.
Input: /Users/anushkadwivedi/Desktop/Personal Projects/trade-reconciliation/artifacts/verification/simulation. Command: evaluate --input /Users/anushkadwivedi/Desktop/Personal Projects/trade-reconciliation/artifacts/verification/simulation --output /Users/anushkadwivedi/Desktop/Personal Projects/trade-reconciliation/artifacts/verification/results.md.

| Break type | Expected | Observed | True positives | Precision | Recall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Quantity mismatch | 44 | 44 | 44 | 1.000 | 1.000 |

Latency over 344 stored samples, raw publication to database commit (ms): p50=52052.81, p95=53734.61, p99=53794.45.

Positions match ground truth: True.

Misses: .

False positives: .

The seeded simulator currently injects quantity mismatches followed by corrections. An out-of-order correction can arrive before the mismatched version, so a final-state reconciler may never observe that transient break.


The interruption run includes consumer-group recovery time in the latency samples.

```json
{
  "seed": 42,
  "trades": 100,
  "fault_rate": "0.2",
  "forced_worker_kills": 3,
  "stored_events": 344,
  "position_rebuild_identical": true,
  "event_log_sha256": "4169e36e02f19fc9fa1ab459e86f21b1fe405f5284dc57bc6b4fa55c94eed4c1",
  "platform": "macOS-27.2.1-arm64-arm-64bit",
  "processor": "arm",
  "command": "python3 tools/verify-local.py --count 100 --seed 42 --restarts 3 --output artifacts/verification"
}

```

## Domain microbenchmarks

Command: dotnet run -c Release --no-build --project bench/TradeReconciliation.Benchmarks -- --filter '*' --job short --warmupCount 1 --iterationCount 3

```

BenchmarkDotNet v0.15.8, macOS 27.2.1 (26B131) [Darwin 27.2.0]
Apple M3 Pro, 1 CPU, 12 logical and 12 physical cores
.NET SDK 10.0.403
  [Host]     : .NET 10.0.14 (10.0.14, 10.0.1426.52326), Arm64 RyuJIT armv8.0-a
  Job-FGEKWY : .NET 10.0.14 (10.0.14, 10.0.1426.52326), Arm64 RyuJIT armv8.0-a

IterationCount=3  LaunchCount=1  WarmupCount=1

```
| Method           | Mean      | Error     | StdDev    | Gen0    | Gen1   | Allocated |
|----------------- |----------:|----------:|----------:|--------:|-------:|----------:|
| ParseJson        |  2.506 μs | 0.0481 μs | 0.0026 μs |  0.1297 |      - |   1.06 KB |
| ProjectPositions | 79.936 μs | 8.2151 μs | 0.4503 μs | 19.5313 | 2.3193 | 159.66 KB |
