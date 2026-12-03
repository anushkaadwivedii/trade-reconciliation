# Read the project in this order

1. tests/TradeReconciliation.Tests/TradeReconcilerTests.cs — the original 100 → 90 → 100 example.
2. src/TradeReconciliation/TradeReconciler.cs — records, enums, dictionaries, break lifecycle.
3. src/TradeReconciliation/Platform/TradeEvent.cs — canonical contract and validation.
4. src/TradeReconciliation/Platform/FeedAdapter.cs — JSON and FIX-style field mapping.
5. src/TradeReconciliation/Platform/Projection.cs — folding, cancellations, positions, reconciliation.
6. src/TradeReconciliation.Platform/Store.cs — SQL parameters, connections, transactions, constraints, replay.
7. src/TradeReconciliation.Platform/Pipeline.cs — producers, consumers, raw archival, dead letters.
8. tests/TradeReconciliation.IntegrationTests/PipelineTests.cs — restart and redelivery against real services.
9. src/TradeReconciliation.Platform/Program.cs — app commands and HTTP endpoints.

| C#/.NET | Java comparison |
| --- | --- |
| record | record |
| Dictionary | HashMap |
| LINQ GroupBy/Select | Stream collectors/map |
| async Task | asynchronous operation, often CompletableFuture |
| using / await using | try-with-resources |
| NpgsqlConnection/Command | JDBC Connection/PreparedStatement |
| xUnit Fact/Theory | JUnit Test/ParameterizedTest |
| csproj / NuGet | pom.xml / Maven |
| dotnet test | Maven or Gradle test task |

Trace one report through each step, then explain the database-commit/Kafka-offset failure window. Be explicit about the single partition, replay-based projections, simulated formats, and actual test scale.
