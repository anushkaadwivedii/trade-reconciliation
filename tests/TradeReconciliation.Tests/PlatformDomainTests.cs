using System;
using System.Linq;
using TradeReconciliation.Platform;
using Xunit;

namespace TradeReconciliation.Tests;

public sealed class PlatformDomainTests
{
    private static readonly DateTimeOffset Time = new(2026, 1, 5, 14, 0, 0, TimeSpan.Zero);

    private static TradeEvent Event(long sequence, long quantity, decimal price, Side side = Side.Buy,
        string trade = "T1", int version = 1, EventType type = EventType.New, Feed source = Feed.Internal) =>
        TradeEvent.Create(source, sequence, trade, version, type, "XYZ", side, quantity, price,
            "USD", "ACCOUNT-1", Time.AddSeconds(sequence), Time.AddSeconds(sequence));

    [Fact]
    public void AverageCostHandlesPartialCloseAndFlip()
    {
        var events = new[] { Event(1, 100, 10), Event(2, 100, 12, trade: "T2"),
            Event(3, 50, 15, Side.Sell, "T3"), Event(4, 200, 9, Side.Sell, "T4") };
        var position = Assert.Single(Projection.Positions(events));
        Assert.Equal(-50, position.NetQuantity);
        Assert.Equal(9m, position.AveragePrice);
        Assert.Equal(-100m, position.RealizedPnl);
    }

    [Fact]
    public void CorrectionsAndCancelRebuildPositionsInAnyArrivalOrder()
    {
        var original = Event(1, 100, 10);
        var correction = Event(2, 90, 11, version: 2, type: EventType.Amend);
        var cancel = Event(3, 90, 11, version: 3, type: EventType.Cancel);
        Assert.Equal(90, Assert.Single(Projection.Positions(new[] { correction, original })).NetQuantity);
        Assert.Empty(Projection.Positions(new[] { cancel, original, correction }));
        Assert.Equal(100, Assert.Single(Projection.Positions(new[] { original, correction }, original.ReceivedTimeUtc)).NetQuantity);
    }

    [Fact]
    public void BothBrokersAndIndependentBreakTypesAreCompared()
    {
        var internalTrade = Event(1, 100, 10);
        var brokerA = Event(1, 90, 10, source: Feed.BrokerA);
        var brokerB = Event(1, 100, 11, source: Feed.BrokerB);
        var issues = Projection.Issues(new[] { internalTrade, brokerA, brokerB }, [], new());
        Assert.Contains(issues, issue => issue.Type == "QUANTITY_MISMATCH" && issue.Broker == Feed.BrokerA);
        Assert.Contains(issues, issue => issue.Type == "PRICE_MISMATCH" && issue.Broker == Feed.BrokerB);
        var tolerance = Projection.Issues(new[] { internalTrade, brokerA, brokerB }, [], new(1m));
        Assert.DoesNotContain(tolerance, issue => issue.Type == "PRICE_MISMATCH");
    }

    [Fact]
    public void GracePeriodUsesOtherFeedAndStrictBoundary()
    {
        var trade = Event(1, 100, 10);
        var watermark = new Watermark(Feed.BrokerA, trade.ExecTimeUtc.AddSeconds(30));
        Assert.DoesNotContain(Projection.Issues([trade], [watermark], new()), x => x.Type == "MISSING_EXTERNAL");
        Assert.Contains(Projection.Issues([trade], [watermark with { EventTimeUtc = watermark.EventTimeUtc.AddTicks(10) }], new()),
            x => x.Type == "MISSING_EXTERNAL" && x.Broker == Feed.BrokerA);
    }

    [Fact]
    public void SequenceGapDisappearsWhenMissingEventArrives()
    {
        var first = Event(1, 100, 10);
        var third = Event(3, 100, 10, trade: "T3");
        Assert.Contains(Projection.Issues([third, first], [], new()), x => x.Type == "SEQUENCE_GAP");
        Assert.DoesNotContain(Projection.Issues([third, first, Event(2,100,10,trade:"T2")], [], new()),
            x => x.Type == "SEQUENCE_GAP");
    }

    [Fact]
    public void SimulatorIsSeededAndAdaptersAgreeOnTradeIdentity()
    {
        var first = Simulator.Generate(42, 20, 0);
        var second = Simulator.Generate(42, 20, 0);
        Assert.Equal(first, second);
        foreach (var sample in first)
        {
            var decoded = FeedAdapter.Parse(sample.Event.Source, sample.Payload, sample.Event.ReceivedTimeUtc);
            Assert.Equal(sample.Event with { RawRef = "" }, decoded);
        }
        Assert.Empty(Projection.Issues(first.Select(x => x.Event).ToArray(), [], new()));
    }

    [Fact]
    public void DecimalPrecisionAndUtcValidationRejectInvalidCanonicalEvents()
    {
        Assert.Throws<FormatException>(() => (Event(1,100,10) with { Price = 1.123456789m }).Validate());
        Assert.Throws<FormatException>(() => (Event(1,100,10) with { ExecTimeUtc = Time.ToOffset(TimeSpan.FromHours(1)) }).Validate());
    }
    [Fact]
    public void FiftyArrivalPermutationsHaveTheSameFinalPosition()
    {
        var events = new[] { Event(1,100,10), Event(2,120,11,version:2,type:EventType.Amend),
            Event(3,50,15,Side.Sell,"T2"), Event(4,100,9,Side.Sell,"T3") };
        var expected = Projection.Positions(events);
        for (var seed = 0; seed < 50; seed++)
        {
            var random = new Random(seed);
            var shuffled = events.OrderBy(_ => random.Next()).ToArray();
            Assert.Equal(expected, Projection.Positions(shuffled));
        }
    }

    [Fact]
    public void ClosingAShortPositionRealizesProfitAndCancelRestoresIt()
    {
        var shortTrade = Event(1,100,10,Side.Sell);
        var close = Event(2,40,8,Side.Buy,"T2");
        var position = Assert.Single(Projection.Positions([shortTrade,close]));
        Assert.Equal(-60, position.NetQuantity);
        Assert.Equal(10m, position.AveragePrice);
        Assert.Equal(80m, position.RealizedPnl);
        var cancellation = close with { Version=2,SourceSequence=3,EventType=EventType.Cancel };
        var restored = Assert.Single(Projection.Positions([shortTrade,close,cancellation]));
        Assert.Equal(-100,restored.NetQuantity);
        Assert.Equal(0m,restored.RealizedPnl);
    }

    [Fact]
    public void OneSidedCancellationCreatesACancelMismatch()
    {
        var own = Event(1,100,10) with { EventType=EventType.Cancel };
        var broker = Event(1,100,10,source:Feed.BrokerA);
        Assert.Contains(Projection.Issues([own,broker],[],new()), x=>x.Type=="CANCEL_MISMATCH");
        Assert.DoesNotContain(Projection.Issues([own,broker with { EventType=EventType.Cancel }],[],new()),
            x=>x.Type=="CANCEL_MISMATCH");
    }

    [Fact]
    public void AdaptersRejectExcessiveRawPricePrecisionBeforeDecimalRounding()
    {
        var payload = FeedAdapter.Encode(Event(1,100,10)).Replace("\"price\":10","\"price\":10.000000000000000000000000000001");
        Assert.Throws<FormatException>(()=>FeedAdapter.Parse(Feed.Internal,payload,Time));
    }

}
