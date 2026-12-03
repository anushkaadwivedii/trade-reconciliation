using System;
using System.Collections.Generic;
using System.Linq;

namespace TradeReconciliation.Platform;

/// <summary>Rebuildable projections. Corrections replace the source's full trade state.</summary>
public static class Projection
{
    public static IReadOnlyList<TradeEvent> Current(IEnumerable<TradeEvent> events, DateTimeOffset? asOf = null) =>
        events.Where(x => asOf is null || x.ReceivedTimeUtc <= asOf)
            .GroupBy(x => (x.Source, x.TradeRef))
            .Select(g => g.OrderByDescending(x => x.Version).ThenByDescending(x => x.SourceSequence).First())
            .OrderBy(x => x.ExecTimeUtc).ThenBy(x => x.TradeRef, StringComparer.Ordinal).ToArray();

    public static IReadOnlyList<Position> Positions(IEnumerable<TradeEvent> events, DateTimeOffset? asOf = null)
    {
        var positions = new List<Position>();
        foreach (var group in Current(events, asOf)
            .Where(x => x.Source == Feed.Internal && x.EventType != EventType.Cancel)
            .GroupBy(x => (x.Account, x.Symbol, x.Currency)).OrderBy(x => x.Key))
        {
            long net = 0;
            decimal average = 0, realized = 0, mark = 0;
            foreach (var fill in group)
            {
                var signed = fill.Side == Side.Buy ? fill.Quantity : -fill.Quantity;
                if (net == 0 || Math.Sign(net) == Math.Sign(signed))
                {
                    average = (average * Math.Abs(net) + fill.Price * fill.Quantity)
                        / (Math.Abs(net) + fill.Quantity);
                }
                else
                {
                    var closed = Math.Min(Math.Abs(net), fill.Quantity);
                    realized += (fill.Price - average) * closed * Math.Sign(net);
                    if (fill.Quantity > Math.Abs(net)) average = fill.Price;
                }
                net = checked(net + signed);
                if (net == 0) average = 0;
                mark = fill.Price;
            }
            positions.Add(new(group.Key.Account, group.Key.Symbol, group.Key.Currency, net,
                average, realized, mark, (mark - average) * net));
        }
        return positions;
    }

    public static IReadOnlyList<Issue> Issues(IReadOnlyList<TradeEvent> events,
        IReadOnlyList<Watermark> watermarks, ReconciliationOptions options)
    {
        if (options.PriceTolerance < 0 || options.GraceSeconds < 0)
            throw new ArgumentOutOfRangeException(nameof(options));
        var issues = new List<Issue>();
        var current = Current(events);
        var progress = watermarks.GroupBy(x => x.Source).ToDictionary(g => g.Key, g => g.Max(x => x.EventTimeUtc));
        foreach (var group in current.GroupBy(x => x.TradeRef))
        {
            var own = group.SingleOrDefault(x => x.Source == Feed.Internal);
            foreach (var broker in new[] { Feed.BrokerA, Feed.BrokerB })
            {
                var external = group.SingleOrDefault(x => x.Source == broker);
                if (own is null || external is null)
                {
                    var present = own ?? external;
                    var missing = own is null ? Feed.Internal : broker;
                    if (present is not null && progress.TryGetValue(missing, out var watermark)
                        && watermark - present.ExecTimeUtc > TimeSpan.FromSeconds(options.GraceSeconds))
                        Add(own is null ? "MISSING_INTERNAL" : "MISSING_EXTERNAL", "Counterparty report is missing.");
                    continue;
                }

                var ownCancelled = own.EventType == EventType.Cancel;
                var brokerCancelled = external.EventType == EventType.Cancel;
                if (ownCancelled != brokerCancelled)
                {
                    Add("CANCEL_MISMATCH", "Only one side has cancelled the trade.");
                    continue;
                }
                if (ownCancelled) continue;
                if (own.Quantity != external.Quantity) Add("QUANTITY_MISMATCH", $"{own.Quantity} vs {external.Quantity}");
                if (Math.Abs(own.Price - external.Price) > options.PriceTolerance)
                    Add("PRICE_MISMATCH", FormattableString.Invariant($"{own.Price} vs {external.Price}"));
                if (own.Symbol != external.Symbol || own.Side != external.Side
                    || own.Account != external.Account || own.Currency != external.Currency)
                    Add("FIELD_MISMATCH", "Symbol, side, account, or currency differs.");

                void Add(string type, string details) =>
                    issues.Add(new($"{group.Key}:{broker}:{type}", group.Key, broker, type, details));
            }
        }

        foreach (var source in events.GroupBy(x => x.Source))
        {
            long expected = 1;
            foreach (var sequence in source.Select(x => x.SourceSequence).Distinct().Order())
            {
                if (sequence > expected)
                {
                    var detail = FormattableString.Invariant($"{expected}-{sequence - 1}");
                    issues.Add(new($"{source.Key}:gap:{detail}", "", source.Key, "SEQUENCE_GAP", detail));
                }
                expected = sequence == long.MaxValue ? long.MaxValue : sequence + 1;
            }
        }

        foreach (var duplicate in events.GroupBy(x => (x.Source, x.TradeRef, x.Version)).Where(g => g.Count() > 1))
            issues.Add(new($"{duplicate.Key}:duplicate", duplicate.Key.TradeRef, duplicate.Key.Source,
                "DUPLICATE", "Different source sequence numbers repeat a trade version."));
        return issues.OrderBy(x => x.Key, StringComparer.Ordinal).ToArray();
    }
}
