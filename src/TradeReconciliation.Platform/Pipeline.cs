using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using MongoDB.Bson;
using MongoDB.Driver;
using Serilog;
using TradeReconciliation.Platform;

namespace TradeReconciliation.Runtime;

public static class Pipeline
{
    public static readonly string[] RawTopics = ["raw.internal", "raw.broker-a", "raw.broker-b"];
    public const string Normalized = "trades.normalized";
    public const string DeadLetter = "trades.deadletter";

    public static async Task EnsureTopicsAsync(Settings settings)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = settings.Kafka }).Build();
        foreach (var topic in RawTopics.Append(Normalized).Append(DeadLetter))
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = settings.TopicPrefix + topic, NumPartitions = 1, ReplicationFactor = 1 }],
                    new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });
            }
            catch (CreateTopicsException error) when (error.Results.All(x => x.Error.Code == ErrorCode.TopicAlreadyExists)) { }
        }
    }

    public static IProducer<string, string> Producer(Settings settings) =>
        new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = settings.Kafka,
            EnableIdempotence = true, MessageTimeoutMs = 15000 }).Build();

    public static async Task RunAsync(Settings settings, Store store, bool normalize, CancellationToken stop)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = settings.Kafka,
            GroupId = Environment.GetEnvironmentVariable(normalize ? "NORMALIZER_GROUP" : "LEDGER_GROUP")
                ?? settings.TopicPrefix + (normalize ? "reconflow-normalizer" : "reconflow-ledger"),
            EnableAutoCommit = false, AutoOffsetReset = AutoOffsetReset.Earliest,
            SessionTimeoutMs = 6000, HeartbeatIntervalMs = 2000, MaxPollIntervalMs = 60000
        }).Build();
        using var producer = Producer(settings);
        var mongoSettings = MongoClientSettings.FromConnectionString(settings.Mongo);
        mongoSettings.ServerSelectionTimeout = TimeSpan.FromSeconds(10);
        var archive = new MongoClient(mongoSettings).GetDatabase("reconflow").GetCollection<BsonDocument>("raw_messages");
        consumer.Subscribe((normalize ? RawTopics : [Normalized]).Select(topic => settings.TopicPrefix + topic));
        Log.Information("Listening as {Service}", normalize ? "normalizer" : "ledger");
        try
        {
            while (!stop.IsCancellationRequested)
            {
                ConsumeResult<string, string> record;
                try { record = consumer.Consume(stop); }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { break; }
                // Finish this input before shutdown. Cancellation between DB and offset is safe to replay.
                using var inFlight = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var token = inFlight.Token;
                var timer = Stopwatch.StartNew();
                try
                {
                    if (normalize)
                    {
                        var rawId = $"{record.Topic}:{record.Partition.Value}:{record.Offset.Value}";
                        var raw = new BsonDocument { ["_id"] = rawId, ["topic"] = record.Topic,
                            ["partition"] = record.Partition.Value, ["offset"] = record.Offset.Value,
                            ["payload"] = record.Message.Value is { } payload ? new BsonString(payload) : BsonNull.Value };
                        await archive.ReplaceOneAsync(Builders<BsonDocument>.Filter.Eq("_id", rawId),
                            raw, new ReplaceOptions { IsUpsert = true }, token);
                        var envelope = Normalize(record, settings.TopicPrefix);
                        var key = envelope.Trade?.Symbol ?? $"watermark:{envelope.Watermark!.Source}";
                        await producer.ProduceAsync(settings.TopicPrefix + Normalized,
                            new() { Key = key, Value = JsonSerializer.Serialize(envelope) }, token);
                    }
                    else
                    {
                        var envelope = JsonSerializer.Deserialize<Envelope>(record.Message.Value)
                            ?? throw new FormatException("Empty normalized envelope.");
                        await store.ApplyAsync(envelope, token);
                        await store.RecordLatencyAsync(envelope, token);
                    }
                }
                catch (Exception error) when (error is FormatException or JsonException)
                {
                    await producer.ProduceAsync(settings.TopicPrefix + DeadLetter, new()
                    {
                        Key = $"{record.Topic}:{record.Partition.Value}:{record.Offset.Value}",
                        Value = JsonSerializer.Serialize(new { topic = record.Topic, partition = record.Partition.Value,
                            offset = record.Offset.Value, payload = record.Message.Value, reason = error.Message })
                    }, token);
                    Log.Warning("Rejected {Topic} at {Offset}: {Reason}", record.Topic, record.Offset.Value, error.Message);
                }
                consumer.Commit(record);
                Log.Information("Processed {Topic} {Offset} in {ElapsedMs} ms", record.Topic, record.Offset.Value, timer.Elapsed.TotalMilliseconds);
            }
        }
        finally { consumer.Close(); }
    }

    private static Envelope Normalize(ConsumeResult<string, string> record, string prefix)
    {
        var source = Array.IndexOf(RawTopics, record.Topic[prefix.Length..]) switch
        {
            0 => Feed.Internal, 1 => Feed.BrokerA, 2 => Feed.BrokerB,
            _ => throw new FormatException("Unknown raw feed.")
        };
        DateTimeOffset? published = null;
        if (record.Message.Headers?.TryGetLastBytes("published-at", out var publishedBytes) == true)
            published = DateTimeOffset.Parse(Encoding.UTF8.GetString(publishedBytes), CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind);
        var payload = record.Message.Value ?? throw new FormatException("Missing payload.");
        if (record.Message.Headers?.TryGetLastBytes("kind", out var kind) == true
            && Encoding.UTF8.GetString(kind) == "watermark")
        {
            using var document = JsonDocument.Parse(payload, new JsonDocumentOptions { AllowDuplicateProperties = false });
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("eventTimeUtc", out var time))
                throw new FormatException("Missing watermark eventTimeUtc.");
            var watermark = TradeReportNormalizer.ParseUtcTimestamp(time, "eventTimeUtc");
            return new(null, new(source, watermark), payload, record.Topic, record.Partition.Value, record.Offset.Value, published);
        }
        var received = record.Message.Timestamp.UtcDateTime;
        var trade = FeedAdapter.Parse(source, payload, new DateTimeOffset(received));
        if (record.Message.Key != trade.TradeRef) throw new FormatException("Trade reference and raw Kafka key differ.");
        var rawRef = $"{record.Topic}:{record.Partition.Value}:{record.Offset.Value}";
        return new(trade with { RawRef = rawRef }, null, payload, record.Topic, record.Partition.Value, record.Offset.Value, published);
    }

    public static async Task SimulateAsync(Settings settings, int seed, int count, decimal faultRate,
        string directory, CancellationToken token)
    {
        Directory.CreateDirectory(directory);
        var reports = Simulator.Generate(seed, count, faultRate);
        await File.WriteAllLinesAsync(Path.Combine(directory, "ground_truth.jsonl"),
            reports.Where(x => x.Event.Source == Feed.Internal).Select(x => JsonSerializer.Serialize(x.Event)), token);
        await File.WriteAllLinesAsync(Path.Combine(directory, "injected_faults.jsonl"),
            reports.Where(x => x.Fault is not null).Select(x => JsonSerializer.Serialize(new { x.Event.TradeRef,
                x.Event.Source, type = x.Fault })), token);
        using var producer = Producer(settings);
        foreach (var report in reports)
        {
            await producer.ProduceAsync(settings.TopicPrefix + RawTopics[(int)report.Event.Source], new Message<string, string>
            {
                Key = report.Event.TradeRef, Value = report.Payload,
                Timestamp = new Timestamp(report.Event.ReceivedTimeUtc),
                Headers = new Headers { { "published-at", Encoding.UTF8.GetBytes(DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture)) } }
            }, token);
        }
        foreach (var source in Enum.GetValues<Feed>())
            await producer.ProduceAsync(settings.TopicPrefix + RawTopics[(int)source], new Message<string, string>
            {
                Key = $"watermark:{source}", Headers = new Headers { { "kind", Encoding.UTF8.GetBytes("watermark") } },
                Value = JsonSerializer.Serialize(new { eventTimeUtc = reports.Max(x => x.Event.ExecTimeUtc).AddMinutes(1)
                    .ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ", CultureInfo.InvariantCulture) })
            }, token);
        Log.Information("Published {Count} reports for seed {Seed}", reports.Count, seed);
    }
}
