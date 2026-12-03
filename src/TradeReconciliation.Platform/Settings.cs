using System.Globalization;
using TradeReconciliation.Platform;

namespace TradeReconciliation.Runtime;

public sealed record Settings(string Postgres, string Kafka, string Mongo, ReconciliationOptions Rules, string TopicPrefix = "")
{
    public static Settings FromEnvironment()
    {
        var tolerance = decimal.Parse(Environment.GetEnvironmentVariable("PRICE_TOLERANCE") ?? "0", CultureInfo.InvariantCulture);
        var grace = int.Parse(Environment.GetEnvironmentVariable("MISSING_REPORT_GRACE_SECONDS") ?? "30", CultureInfo.InvariantCulture);
        if (tolerance < 0 || grace < 0) throw new FormatException("Tolerance and grace period must be nonnegative.");
        return new(
            Environment.GetEnvironmentVariable("TRADE_DB_CONNECTION")
                ?? "Host=localhost;Port=5432;Database=trades;Username=trade_demo;Password=trade_demo_local",
            Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9092",
            Environment.GetEnvironmentVariable("MONGO_CONNECTION") ?? "mongodb://localhost:27017",
            new(tolerance, grace), Environment.GetEnvironmentVariable("TOPIC_PREFIX") ?? "");
    }
}
