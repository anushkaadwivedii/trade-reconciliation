# Architecture and interview walkthrough

The first learning exercise is TradeReconciler.cs and TradeReconcilerTests.cs. The full application uses the canonical model under src/TradeReconciliation/Platform.

The flow is seeded simulator → three raw Kafka topics → normalizer → MongoDB raw archive and normalized Kafka topic → ledger/reconciler → PostgreSQL event log, positions, and breaks → monitor API and SSE dashboard.

## Domain and adapters

Internal JSON, Broker A JSON, and Broker B FIX-style text represent the same execution. Adapters map the different fields into one TradeEvent. This simulated FIX-style format uses a small tag set and does not implement the full FIX protocol.

The event includes source sequence, version, event type, account, symbol, side, quantity, price, currency, execution time, receipt time, and the archived raw reference. IDs derive from source plus sequence.

C# decimal stores prices. Input rejects any price requiring rounding to fit PostgreSQL NUMERIC(18,8). Position averages can be repeating fractions and use decimal's finite precision. Portfolio valuation remains separated by currency.

## Current state and positions

Every accepted source event is appended. Lower versions arriving later are recorded as STALE. Current state chooses the largest (version, source sequence) per source and trade. Amend replaces a complete report. Cancel removes the trade from the active position projection. Sorting active internal fills by execution time and trade reference makes final positions independent of arrival order.

Average-cost positions track quantity, entry price, realized P&L, and the last executed internal price as their mark. Partial closes realize P&L for closed units. A flip closes the old position and opens the remainder at the new price. As-of queries filter by receipt time before folding versions.

## Delivery and recovery

The normalizer archives raw messages under topic, partition and offset before publishing normalized records. A replay can publish a normalized message again. PostgreSQL's unique source-sequence constraint and content comparison prevent duplicate economic effects.

The ledger appends events and updates projections in a database transaction before committing the Kafka offset. Redelivery after a process interruption recognizes the saved event.

A global advisory lock serializes ledger transactions. Projections rebuild from history for clarity and cost more as the log grows. This is a local educational implementation. Incremental projections and partition-local transactions would be next steps after measuring the baseline.

DbUp migrations use a database lock to protect concurrent service startup. Existing learning tables remain in public; the full application owns the reconflow schema.

## Reconciliation and history

Each broker is compared independently with internal current state. Quantity, price with configured tolerance, field differences, cancellation disagreement, missing reports, source sequence gaps, and duplicate trade versions can open breaks. Later reports resolve breaks. A reopened issue creates a new episode. Acknowledgments include a note.

Watermarks are explicit feed statements. Missing-report checks use the missing side's watermark and a strict execution-plus-grace cutoff. The demo normalized topic has one partition. Many partitions would require per-partition watermarks and their minimum.

## Operations

The API exposes health, events, positions with optional asOf, breaks, Prometheus metrics, and an SSE stream. Health currently checks PostgreSQL. Raw-publication-to-database latency samples use a simulator measurement header, while business rules use event time.

The original spec suggested React. This version serves a small static dashboard from ASP.NET Core so the app has one deployment. It is a local developer tool with no authentication or TLS.
