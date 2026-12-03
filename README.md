# Trade Reconciliation

A local C#/.NET 10 portfolio application for normalizing simulated trade feeds, recording immutable events, reconciling two brokers against internal records, and rebuilding positions and P&L.

The original 100 → 90 → corrected-to-100 learning exercise remains in TradeReconciler.cs. The full application is in src/TradeReconciliation.Platform.

## Run the complete demo

Install Docker with Compose 2.24.4 or later, then run:

```sh
./tools/demo.sh
```

Open http://localhost:5080 for live positions and break history. The command starts Kafka, PostgreSQL, MongoDB, the normalizer, the ledger/reconciler, and the API, then publishes a seeded 100-trade simulation. Startup and catch-up take time; the dashboard updates automatically.

The pipeline is simulator → raw Kafka topics → normalizer and MongoDB archive → normalized Kafka topic → PostgreSQL event log and projections → API and SSE dashboard.

Stop the stack with:

```sh
docker compose -f compose.yaml -f compose.platform.yaml down
```

The database volumes keep history. For a different independent simulation, use a new PostgreSQL database and TOPIC_PREFIX. Source sequences belong to a feed dataset. Reusing a sequence with different content is rejected.

## Build and test

```sh
dotnet build TradeReconciliation.slnx -c Release
dotnet test tests/TradeReconciliation.Tests -c Release --no-build
dotnet test tests/TradeReconciliation.IntegrationTests -c Release --no-build
```

The integration test starts temporary Kafka, PostgreSQL, and MongoDB containers. For existing isolated services, set IT_POSTGRES, IT_KAFKA, and IT_MONGO instead. The existing-service path creates a separate PostgreSQL database per run and uses the test broker's default topics; use a dedicated test broker. It verifies normalization, archival, ground-truth positions, correction history, restart, duplicate delivery, dead-letter delivery, and rebuild.

## Run processes directly

With .NET 10 and the infrastructure already running:

```sh
docker compose up -d --wait
export TRADE_DB_CONNECTION='Host=localhost;Database=trades;Username=trade_demo;Password=trade_demo_local'
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export MONGO_CONNECTION=mongodb://localhost:27017
dotnet run --project src/TradeReconciliation.Platform -- normalizer
# In another terminal with the same environment:
dotnet run --project src/TradeReconciliation.Platform -- worker
# In another:
dotnet run --project src/TradeReconciliation.Platform -- serve
# Publish data:
dotnet run --project src/TradeReconciliation.Platform -- simulate --seed 42 --count 100 --fault-rate 0.2
```

Compose credentials are for this local demo. The API binds to localhost by default. Connection strings and production credentials belong in environment variables.

## Commands

| Command | Purpose |
| --- | --- |
| migrate | Apply journaled DbUp SQL migrations |
| normalizer | Archive raw messages, validate all three feed formats, publish normalized events |
| worker | Save events and rebuild position and reconciliation projections transactionally |
| serve | Host the local API and live dashboard |
| simulate | Seeded trades, broker quantity faults and corrections, ground-truth and fault files |
| rebuild | Rebuild current projections from the append-only event log |
| replay-source --source BrokerA --sequence 5 | Republish a sequence available in the raw MongoDB archive |
| evaluate --input artifacts/simulation --output artifacts/results.md | Compare observed quantity breaks and positions against the answer files |

The original commands in src/TradeReconciliation.KafkaDemo continue to run separately for learning. Their trade-reports.* topics and public database tables are separate from the full app.

## HTTP API

| Endpoint | Purpose |
| --- | --- |
| GET /health | PostgreSQL readiness |
| GET /events | Accepted canonical events in storage order |
| GET /positions | Current average-cost positions |
| GET /positions?asOf=2026-01-05T14:00:01Z | Positions using only reports received by the cutoff |
| GET /breaks | All break episodes and their lifecycle |
| POST /breaks/{id}/acknowledge | Acknowledge an open break with a JSON note |
| GET /metrics | Prometheus event and break counts |
| GET /stream | Server-sent position and break snapshots |

## Configuration

| Variable | Default |
| --- | --- |
| TRADE_DB_CONNECTION | Local Compose PostgreSQL connection |
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 |
| MONGO_CONNECTION | mongodb://localhost:27017 |
| TOPIC_PREFIX | Empty; use separate topics for independent datasets |
| PRICE_TOLERANCE | 0, exact decimal price comparison |
| MISSING_REPORT_GRACE_SECONDS | 30 |
| NORMALIZER_GROUP / LEDGER_GROUP | Prefix plus reconflow-normalizer / reconflow-ledger |
| ASPNETCORE_URLS | http://127.0.0.1:5080 |

Watermark and trade events use UTC with up to microsecond precision. Money uses decimal with PostgreSQL NUMERIC(18,8). Configure the same rules across workers sharing a database.

## Repeatable recovery and performance checks

Against a dedicated empty database and Kafka topic prefix:

```sh
python3 tools/verify-local.py --seed 42 --count 100 --restarts 3
dotnet run -c Release --project bench/TradeReconciliation.Benchmarks -- --filter '*' --job short --warmupCount 1 --iterationCount 3
```

The verification script kills the ledger worker, restarts it, checks the final event count and positions, verifies the API, and confirms an identical position rebuild. Results and logs go under artifacts. BenchmarkDotNet writes its raw reports under BenchmarkDotNet.Artifacts.

Measured outputs are in docs/results.md. The short benchmark job is a local baseline with three iterations.

## Status and limitations

- Implemented: three-feed normalization, versioned events and cancellations, quantity/price/missing/field/cancel reconciliation, gap detection, duplicate handling, historical breaks, average-cost positions and P&L, receipt-time queries, raw archival, recovery, dead letters, monitoring, simulation, evaluation, and automated tests.
- The seeded fault injector currently covers quantity mismatches and corrective amendments. Other cases have domain tests or can be submitted manually.
- One Kafka partition and a global ledger transaction lock keep the ordering and recovery easy to inspect. Recomputing projections per event is intentionally simple and limits throughput.
- Gap replay requires the missing event to exist in the raw archive. Upstream requests and randomized multi-service chaos equivalence remain future work.
- The dashboard uses browser JavaScript served by ASP.NET Core. It has no authentication or TLS and is intended for local use.
- Optional LLM triage, public-market pricing, and the C++ adapter need external service choices or actual event formats.

See docs/architecture.md for design decisions, docs/learning-guide.md for a file-by-file reading order, and docs/scope.md for the original roadmap's remaining stretch items.
