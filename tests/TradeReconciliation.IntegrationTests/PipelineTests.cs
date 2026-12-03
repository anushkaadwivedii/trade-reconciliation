using System.Text.Json;
using Confluent.Kafka;
using MongoDB.Bson;
using MongoDB.Driver;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.MongoDb;
using Testcontainers.PostgreSql;
using TradeReconciliation.Platform;
using TradeReconciliation.Runtime;
using Xunit;

namespace TradeReconciliation.IntegrationTests;

public sealed class PipelineTests
{
    [Fact]
    public async Task PipelineArchivesReconcilesRejectsAndRecovers()
    {
        var external = Environment.GetEnvironmentVariable("IT_POSTGRES");
        await using var kafka = external is null ? new KafkaBuilder("confluentinc/cp-kafka:7.8.3").WithKRaft().Build() : null;
        await using var postgres = external is null ? new PostgreSqlBuilder("postgres:17").Build() : null;
        await using var mongo = external is null ? new MongoDbBuilder("mongo:8.0").Build() : null;
        Settings settings;
        if (external is null)
        {
            await Task.WhenAll(kafka!.StartAsync(TestContext.Current.CancellationToken), postgres!.StartAsync(TestContext.Current.CancellationToken), mongo!.StartAsync(TestContext.Current.CancellationToken));
            settings = new(postgres!.GetConnectionString(), kafka!.GetBootstrapAddress(), mongo!.GetConnectionString(), new());
        }
        else
        {
            var databaseName = "it_" + Guid.NewGuid().ToString("N");
            await using var admin = new NpgsqlConnection(external);
            await admin.OpenAsync(TestContext.Current.CancellationToken);
            await using var create = new NpgsqlCommand($"CREATE DATABASE {databaseName}", admin);
            await create.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            settings = new(new NpgsqlConnectionStringBuilder(external) { Database = databaseName }.ConnectionString,
                Environment.GetEnvironmentVariable("IT_KAFKA")!, Environment.GetEnvironmentVariable("IT_MONGO")!, new());
        }

        await using var store = new Store(settings);
        store.Migrate();
        await Pipeline.EnsureTopicsAsync(settings);
        using var stopNormalizer = new CancellationTokenSource();
        using var stopWorker = new CancellationTokenSource();
        var normalizer = Task.Run(() => Pipeline.RunAsync(settings, store, true, stopNormalizer.Token), TestContext.Current.CancellationToken);
        var worker = Task.Run(() => Pipeline.RunAsync(settings, store, false, stopWorker.Token), TestContext.Current.CancellationToken);
        using var producer = Pipeline.Producer(settings);
        var directory = Path.Combine(Path.GetTempPath(), "reconflow-it-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            await Pipeline.SimulateAsync(settings, 42, 10, 0, directory, TestContext.Current.CancellationToken);
            await Eventually(async () => (await store.EventsAsync(TestContext.Current.CancellationToken)).Count >= 30, normalizer, worker);
            var truth = Simulator.Generate(42, 10, 0).Where(x => x.Event.Source == Feed.Internal).Select(x => x.Event);
            Assert.Equal(JsonSerializer.Serialize(Projection.Positions(truth)),
                JsonSerializer.Serialize(Projection.Positions(await store.EventsAsync(TestContext.Current.CancellationToken))));

            var time = new DateTimeOffset(2026, 1, 5, 14, 0, 0, TimeSpan.Zero);
            var internalTrade = TradeEvent.Create(Feed.Internal, 11, "CORRECTION", 1, EventType.New,
                "XYZ", Side.Buy, 100, 10, "USD", "A", time, time);
            var brokerTrade = TradeEvent.Create(Feed.BrokerA, 11, "CORRECTION", 1, EventType.New,
                "XYZ", Side.Buy, 90, 11, "USD", "A", time, time);
            async Task Send(TradeEvent trade) => await producer.ProduceAsync(Pipeline.RawTopics[(int)trade.Source],
                new() { Key = trade.TradeRef, Value = FeedAdapter.Encode(trade), Timestamp = new Timestamp(trade.ReceivedTimeUtc) }, TestContext.Current.CancellationToken);
            await Send(internalTrade);
            await Send(brokerTrade);
            await Eventually(async () => (await store.BreaksAsync(TestContext.Current.CancellationToken))
                .Any(x => x.TradeRef == "CORRECTION" && x.Type == "PRICE_MISMATCH" && x.Status == "Open"), normalizer, worker);
            var opened = (await store.BreaksAsync(TestContext.Current.CancellationToken))
                .Where(x => x.TradeRef == "CORRECTION" && x.Type is "PRICE_MISMATCH" or "QUANTITY_MISMATCH").ToArray();

            stopWorker.Cancel();
            await worker.WaitAsync(TimeSpan.FromSeconds(35), TestContext.Current.CancellationToken);
            using var restartedStop = new CancellationTokenSource();
            var restarted = Task.Run(() => Pipeline.RunAsync(settings, store, false, restartedStop.Token), TestContext.Current.CancellationToken);
            try
            {
                var corrected = TradeEvent.Create(Feed.BrokerA, 12, "CORRECTION", 2, EventType.Amend,
                    "XYZ", Side.Buy, 100, 10, "USD", "A", time, time.AddSeconds(2));
                await Send(corrected);
                await Send(corrected);
                await Eventually(async () => (await store.BreaksAsync(TestContext.Current.CancellationToken))
                    .Where(x => opened.Select(b => b.Id).Contains(x.Id)).All(x => x.Status == "AutoResolved"), normalizer, restarted);
                Assert.Single(await store.EventsAsync(TestContext.Current.CancellationToken), x => x.EventId == corrected.EventId);

                // This is the DB-commit / Kafka-ack failure window, invoked a second time explicitly.
                var duplicate = new Envelope(corrected, null, FeedAdapter.Encode(corrected), "raw.broker-a", 0, 9999);
                Assert.False(await store.ApplyAsync(duplicate, TestContext.Current.CancellationToken));
                var conflict = corrected with { Quantity = 101 };
                await Assert.ThrowsAsync<FormatException>(() => store.ApplyAsync(duplicate with { Trade = conflict }, TestContext.Current.CancellationToken));

                var marker = "invalid-" + Guid.NewGuid().ToString("N");
                var invalid = await producer.ProduceAsync("raw.internal", new() { Key = marker, Value = "{" }, TestContext.Current.CancellationToken);
                var next = TradeEvent.Create(Feed.Internal, 12, "AFTER-INVALID", 1, EventType.New,
                    "XYZ", Side.Sell, 20, 12, "USD", "A", time, time);
                await Send(next);
                await Eventually(async () => (await store.EventsAsync(TestContext.Current.CancellationToken))
                    .Any(x => x.EventId == next.EventId), normalizer, restarted);
                using var rejected = new ConsumerBuilder<string, string>(new ConsumerConfig
                { BootstrapServers = settings.Kafka, GroupId = "assert-" + Guid.NewGuid(), EnableAutoCommit = false }).Build();
                rejected.Assign(new TopicPartitionOffset(Pipeline.DeadLetter, 0, Offset.Beginning));
                using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
                var rejectionKey = $"raw.internal:{invalid.Partition.Value}:{invalid.Offset.Value}";
                ConsumeResult<string, string> record;
                do { record = rejected.Consume(deadline.Token); } while (record.Message.Key != rejectionKey);
                using var rejection = JsonDocument.Parse(record.Message.Value);
                Assert.Equal("{", rejection.RootElement.GetProperty("payload").GetString());

                var archive = new MongoClient(settings.Mongo).GetDatabase("reconflow").GetCollection<BsonDocument>("raw_messages");
                Assert.True(await archive.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken) >= 30);
                var before = JsonSerializer.Serialize(Projection.Positions(await store.EventsAsync(TestContext.Current.CancellationToken)));
                await store.RebuildAsync(TestContext.Current.CancellationToken);
                Assert.Equal(before, JsonSerializer.Serialize(Projection.Positions(await store.EventsAsync(TestContext.Current.CancellationToken))));
            }
            finally
            {
                restartedStop.Cancel();
                await restarted.WaitAsync(TimeSpan.FromSeconds(35), TestContext.Current.CancellationToken);
            }
        }
        finally
        {
            stopNormalizer.Cancel();
            stopWorker.Cancel();
            await Task.WhenAll(normalizer, worker).WaitAsync(TimeSpan.FromSeconds(35), TestContext.Current.CancellationToken);
            Directory.Delete(directory, true);
        }
    }

    private static async Task Eventually(Func<Task<bool>> condition, params Task[] services)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        while (!await condition())
        {
            foreach (var service in services)
                if (service.IsCompleted) await service;
            await Task.Delay(100, deadline.Token);
        }
    }
}
