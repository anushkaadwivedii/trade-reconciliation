using System.Globalization;
using System.Text.Json;
using MongoDB.Bson;
using MongoDB.Driver;
using Serilog;
using Serilog.Formatting.Json;
using TradeReconciliation.Platform;
using TradeReconciliation.Runtime;

Log.Logger = new LoggerConfiguration().WriteTo.Console(new JsonFormatter()).CreateLogger();
try
{
    var command = args.FirstOrDefault() ?? "serve";
    var settings = Settings.FromEnvironment();
    await using var store = new Store(settings);
    store.Migrate();
    using var stop = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
    using var termination = System.Runtime.InteropServices.PosixSignalRegistration.Create(
        System.Runtime.InteropServices.PosixSignal.SIGTERM, context => { context.Cancel = true; stop.Cancel(); });
    switch (command)
    {
        case "migrate":
            return 0;
        case "normalizer":
        case "worker":
            await Pipeline.EnsureTopicsAsync(settings);
            await Pipeline.RunAsync(settings, store, command == "normalizer", stop.Token);
            return 0;
        case "simulate":
            await Pipeline.EnsureTopicsAsync(settings);
            await Pipeline.SimulateAsync(settings, Integer("--seed", 42), Integer("--count", 100),
                decimal.Parse(Value("--fault-rate", "0.1"), CultureInfo.InvariantCulture),
                Value("--output", "artifacts/simulation"), stop.Token);
            return 0;
        case "rebuild":
            await store.RebuildAsync(stop.Token);
            Log.Information("Rebuilt projections from the event log");
            return 0;
        case "replay-source":
        {
            var source = Enum.Parse<Feed>(Value("--source", "BrokerA"));
            var sequence = long.Parse(Value("--sequence", "1"), CultureInfo.InvariantCulture);
            var archive = new MongoClient(settings.Mongo).GetDatabase("reconflow").GetCollection<BsonDocument>("raw_messages");
            using var producer = Pipeline.Producer(settings);
            var documents = await archive.Find(Builders<BsonDocument>.Filter.Eq("topic", settings.TopicPrefix + Pipeline.RawTopics[(int)source]))
                .Sort(Builders<BsonDocument>.Sort.Ascending("offset")).ToListAsync(stop.Token);
            var found = false;
            foreach (var document in documents)
            {
                try
                {
                    var payload = document["payload"].AsString;
                    var trade = FeedAdapter.Parse(source, payload, DateTimeOffset.UnixEpoch);
                    if (trade.SourceSequence != sequence) continue;
                    await producer.ProduceAsync(settings.TopicPrefix + Pipeline.RawTopics[(int)source],
                        new() { Key = trade.TradeRef, Value = payload }, stop.Token);
                    found = true;
                }
                catch (FormatException) { }
            }
            if (!found) throw new InvalidOperationException("Source sequence is absent from the raw archive.");
            return 0;
        }
        case "evaluate":
            await Evaluation.RunAsync(store, Value("--input", "artifacts/simulation"),
                Value("--output", "artifacts/results.md"), stop.Token);
            return 0;
        case "serve":
            break;
        default:
            Console.Error.WriteLine("Commands: serve, migrate, normalizer, worker, simulate, rebuild, replay-source, evaluate");
            return 2;
    }

    var builder = WebApplication.CreateBuilder([]);
    builder.Host.UseSerilog();
    builder.WebHost.UseStaticWebAssets();
    builder.WebHost.UseUrls(Environment.GetEnvironmentVariable("ASPNETCORE_URLS") ?? "http://127.0.0.1:5080");
    var app = builder.Build();
    app.UseDefaultFiles();
    app.UseStaticFiles();
    app.MapGet("/health", async (CancellationToken token) =>
    {
        try
        {
            await store.EventsAsync(token);
            return Results.Ok(new { status = "healthy", scope = "PostgreSQL" });
        }
        catch (Exception error)
        {
            Log.Error(error, "Database health check failed");
            return Results.StatusCode(503);
        }
    });
    app.MapGet("/positions", async (DateTimeOffset? asOf, CancellationToken token) =>
        Projection.Positions(await store.EventsAsync(token), asOf));
    app.MapGet("/events", async (CancellationToken token) => await store.EventsAsync(token));
    app.MapGet("/breaks", async (CancellationToken token) => await store.BreaksAsync(token));
    app.MapPost("/breaks/{id:guid}/acknowledge", async (Guid id, Acknowledgment body, CancellationToken token) =>
    {
        if (string.IsNullOrWhiteSpace(body.Note)) return Results.BadRequest("A note is required.");
        return await store.AcknowledgeAsync(id, body.Note, token) ? Results.Ok() : Results.NotFound();
    });
    app.MapGet("/metrics", async (CancellationToken token) =>
    {
        var events = await store.EventsAsync(token);
        var breaks = await store.BreaksAsync(token);
        return Results.Text(
            $"# TYPE reconflow_events gauge\nreconflow_events {events.Count}\n"
            + $"# TYPE reconflow_breaks_open gauge\nreconflow_breaks_open {breaks.Count(x => x.Status == "Open")}\n"
            + $"# TYPE reconflow_breaks_resolved gauge\nreconflow_breaks_resolved {breaks.Count(x => x.Status == "AutoResolved")}\n",
            "text/plain; version=0.0.4");
    });
    app.MapGet("/stream", async (HttpContext context) =>
    {
        context.Response.ContentType = "text/event-stream";
        while (!context.RequestAborted.IsCancellationRequested)
        {
            var snapshot = new { positions = Projection.Positions(await store.EventsAsync(context.RequestAborted)),
                breaks = await store.BreaksAsync(context.RequestAborted) };
            await context.Response.WriteAsync($"data: {JsonSerializer.Serialize(snapshot, new JsonSerializerOptions(JsonSerializerDefaults.Web))}\n\n",
                context.RequestAborted);
            await context.Response.Body.FlushAsync(context.RequestAborted);
            await Task.Delay(TimeSpan.FromSeconds(2), context.RequestAborted);
        }
    });
    await app.RunAsync();
    return 0;

    string Value(string option, string fallback)
    {
        var index = Array.IndexOf(args, option);
        return index < 0 ? fallback : index + 1 < args.Length ? args[index + 1]
            : throw new FormatException($"Missing value for {option}.");
    }
    int Integer(string option, int fallback) => int.Parse(Value(option, fallback.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);
}
catch (OperationCanceledException) { return 0; }
catch (Exception error)
{
    Log.Fatal(error, "ReconFlow stopped");
    return 1;
}
finally { await Log.CloseAndFlushAsync(); }

internal sealed record Acknowledgment(string Note);
