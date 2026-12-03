using System;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace TradeReconciliation.Platform;

public enum Feed { Internal, BrokerA, BrokerB }
public enum EventType { New, Amend, Cancel }
public enum Side { Buy, Sell }

/// <summary>A complete, immutable report of one source's trade version.</summary>
public sealed record TradeEvent(
    Guid EventId, Feed Source, long SourceSequence, string TradeRef, int Version, EventType EventType,
    string Symbol, Side Side, long Quantity, decimal Price, string Currency, string Account,
    DateTimeOffset ExecTimeUtc, DateTimeOffset ReceivedTimeUtc, string RawRef)
{
    public static Guid Id(string key) => new(SHA256.HashData(Encoding.UTF8.GetBytes(key)).AsSpan(0, 16));

    public static TradeEvent Create(Feed source, long sequence, string trade, int version, EventType type,
        string symbol, Side side, long quantity, decimal price, string currency, string account,
        DateTimeOffset execution, DateTimeOffset received) =>
        new(Id(FormattableString.Invariant($"{source}:{sequence}")), source, sequence, trade, version,
            type, symbol, side, quantity, price, currency, account, execution, received, "");

    public void Validate()
    {
        if (!Enum.IsDefined(Source) || !Enum.IsDefined(EventType) || !Enum.IsDefined(Side)
            || SourceSequence <= 0 || Version <= 0 || Quantity <= 0
            || Price <= 0 || Price >= 10_000_000_000m || decimal.Round(Price, 8) != Price
            || string.IsNullOrWhiteSpace(TradeRef) || string.IsNullOrWhiteSpace(Symbol)
            || string.IsNullOrWhiteSpace(Account) || Currency?.Length != 3
            || ExecTimeUtc.Offset != TimeSpan.Zero || ReceivedTimeUtc.Offset != TimeSpan.Zero
            || ExecTimeUtc.Ticks % 10 != 0 || ReceivedTimeUtc.Ticks % 10 != 0
            || EventId != Id(FormattableString.Invariant($"{Source}:{SourceSequence}")))
            throw new FormatException("Invalid canonical trade fields, decimal precision, identity, or UTC timestamps.");
    }
}

public sealed record Watermark(Feed Source, DateTimeOffset EventTimeUtc);
public sealed record ReconciliationOptions(decimal PriceTolerance = 0m, int GraceSeconds = 30);
public sealed record Issue(string Key, string TradeRef, Feed Broker, string Type, string Details);
public sealed record Position(string Account, string Symbol, string Currency, long NetQuantity,
    decimal AveragePrice, decimal RealizedPnl, decimal MarkPrice, decimal UnrealizedPnl);
