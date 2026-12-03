# Implementation status against the original roadmap

The current app is a runnable local portfolio platform. The original Claude-generated spec contains additional research and performance work.

| Area | Current implementation |
| --- | --- |
| Domain | Canonical events, versions, amend/cancel, stale-event storage |
| Normalization | Internal JSON, Broker A JSON, simulated Broker B FIX-style tags |
| Ledger | Append-only PostgreSQL events, idempotent writes, DbUp migrations |
| Archive | Idempotent MongoDB documents per topic/partition/offset |
| Positions | Average cost, long/short/partial close/flip, currencies, rebuild and receipt-time queries |
| Reconciliation | Both brokers, quantity/price/field/cancel differences, missing reports, duplicate versions, gap detection |
| Breaks | Open/resolved episodes, acknowledgment with note |
| Recovery | Offset commits after storage, graceful shutdown, redelivery verification |
| Simulation | Seeded trades, broker quantity faults and corrective amendments, truth and fault files |
| Evaluation | Quantity-break precision/recall, position equality |
| Monitoring | API, SSE dashboard, structured logs, Prometheus counts, latency samples |
| Verification | Domain suite, real-services integration test, forced-worker-interruption script |
| Packaging | Docker, Compose, solution, GitHub Actions |
| Benchmarking | BenchmarkDotNet parsing and position workloads |

## Remaining original stretch work

- Arbitrary simulator delays, independent fault-rate controls, injected cancels, price faults, and dropped sequences. These inputs can be supplied manually.
- Automatic gap-recovery requests. The replay-source command republishes an archived source sequence; events absent from the archive need upstream recovery data.
- Persistent position snapshots for faster as-of queries; current queries rebuild from history.
- Randomized multi-service chaos equivalence tests. The verification script interrupts the ledger at deterministic intervals and validates final positions.
- Consumer-lag charts and production-scale performance tuning.
- React frontend; the delivered dashboard is hosted by ASP.NET Core.
- Optional LLM triage, public market prices, and the C++ adapter, which need separately selected services and the engine's actual output format.

Only describe implemented features and actual measured scale on a resume.
