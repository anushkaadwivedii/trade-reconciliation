using System;
using System.Collections.Generic;

namespace TradeReconciliation.Platform;

public sealed record SimulatedReport(TradeEvent Event, string Payload, string? Fault);

/// <summary>Generates reproducible ground truth and faults. Timestamps never depend on wall-clock time.</summary>
public static class Simulator
{
    public static IReadOnlyList<SimulatedReport> Generate(int seed, int count, decimal faultRate)
    {
        if (count < 1 || faultRate < 0 || faultRate > 1) throw new ArgumentOutOfRangeException(nameof(count));
        var random = new Random(seed);
        var start = new DateTimeOffset(2026, 1, 5, 14, 0, 0, TimeSpan.Zero);
        var sequences = new long[3];
        var reports = new List<SimulatedReport>();
        for (var i = 0; i < count; i++)
        {
            var trade = FormattableString.Invariant($"S{seed}-T{i:D6}");
            var quantity = random.Next(1, 101);
            var price = random.Next(100, 10000) / 100m;
            var side = random.Next(2) == 0 ? Side.Buy : Side.Sell;
            foreach (var source in Enum.GetValues<Feed>())
            {
                var faulty = source != Feed.Internal && (decimal)random.NextDouble() < faultRate;
                var report = TradeEvent.Create(source, ++sequences[(int)source], trade, 1, EventType.New,
                    $"SYM{i % 20:D2}", side, quantity, price, "USD", $"ACCOUNT-{i % 3}",
                    start.AddSeconds(i), start.AddSeconds(i));
                var fault = faulty ? "QUANTITY_MISMATCH" : null;
                var emitted = faulty ? report with { Quantity = quantity + 1 } : report;
                reports.Add(new(emitted, FeedAdapter.Encode(emitted), fault));
                if (faulty)
                {
                    var correction = report with { SourceSequence = ++sequences[(int)source], Version = 2,
                        EventType = EventType.Amend, ReceivedTimeUtc = start.AddSeconds(i).AddMilliseconds(500) };
                    correction = correction with { EventId = TradeEvent.Id(FormattableString.Invariant($"{source}:{correction.SourceSequence}")) };
                    reports.Add(new(correction, FeedAdapter.Encode(correction), "CORRECTION"));
                }
            }
        }
        return reports;
    }
}
