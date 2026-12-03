using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace TradeReconciliation.Platform;

/// <summary>Maps internal JSON, broker JSON, and a simulated FIX-style feed to the canonical event.</summary>
public static class FeedAdapter
{
    public static TradeEvent Parse(Feed source, string payload, DateTimeOffset received)
    {
        try
        {
            using var document = JsonDocument.Parse(source == Feed.BrokerB ? FixToJson(payload) : payload,
                new JsonDocumentOptions { AllowDuplicateProperties = false });
            var root = document.RootElement;
            var broker = source == Feed.BrokerA;
            string Text(string own, string other) => root.GetProperty(broker ? other : own).GetString()
                ?? throw new FormatException($"Missing {own}.");
            long Number(string own, string other) => root.GetProperty(broker ? other : own).GetInt64();
            var timestamp = TradeReportNormalizer.ParseUtcTimestamp(
                root.GetProperty(broker ? "executed_at" : "execTimeUtc"), "execution time");
            var result = TradeEvent.Create(source, Number("sourceSequence", "sequence"),
                Text("tradeRef", "execution_id"), checked((int)Number("version", "revision")),
                Enum.Parse<EventType>(Text("eventType", "action"), false), Text("symbol", "ticker"),
                Enum.Parse<Side>(Text("side", "direction"), false), Number("quantity", "qty"),
                ParsePrice(root.GetProperty(broker ? "px" : "price").GetRawText()),
                Text("currency", "ccy"), Text("account", "book"), timestamp, received);
            result.Validate();
            return result;
        }
        catch (Exception error) when (error is JsonException or KeyNotFoundException or InvalidOperationException
            or OverflowException or ArgumentException)
        {
            throw new FormatException("Invalid trade payload or required field.", error);
        }
    }

    public static string Encode(TradeEvent trade)
    {
        if (trade.Source == Feed.BrokerB)
        {
            if (new[] { trade.TradeRef, trade.Symbol, trade.Account, trade.Currency }.Any(x => x.Contains('|') || x.Contains('=')))
                throw new FormatException("FIX fields cannot contain delimiters.");
            return FormattableString.Invariant(
                $"17={trade.TradeRef}|34={trade.SourceSequence}|9001={trade.Version}|150={trade.EventType}|55={trade.Symbol}|54={trade.Side}|32={trade.Quantity}|31={trade.Price}|15={trade.Currency}|1={trade.Account}|60={trade.ExecTimeUtc:yyyy-MM-ddTHH:mm:ss.ffffffZ}");
        }
        return trade.Source == Feed.Internal
            ? JsonSerializer.Serialize(new { tradeRef = trade.TradeRef, sourceSequence = trade.SourceSequence,
                version = trade.Version, eventType = trade.EventType.ToString(), symbol = trade.Symbol,
                side = trade.Side.ToString(), quantity = trade.Quantity, price = trade.Price, currency = trade.Currency,
                account = trade.Account, execTimeUtc = trade.ExecTimeUtc.ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ", CultureInfo.InvariantCulture) })
            : JsonSerializer.Serialize(new { execution_id = trade.TradeRef, sequence = trade.SourceSequence,
                revision = trade.Version, action = trade.EventType.ToString(), ticker = trade.Symbol,
                direction = trade.Side.ToString(), qty = trade.Quantity, px = trade.Price, ccy = trade.Currency,
                book = trade.Account, executed_at = trade.ExecTimeUtc.ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ", CultureInfo.InvariantCulture) });
    }

    private static decimal ParsePrice(string value)
    {
        if (!Regex.IsMatch(value, @"\A[0-9]{1,10}(\.[0-9]{1,8})?\z")
            || !decimal.TryParse(value, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var price)
            || price <= 0)
            throw new FormatException("Price must be a positive decimal fitting NUMERIC(18,8).");
        return price;
    }

    private static string FixToJson(string payload)
    {
        var fields = payload.Split('|').Select(part => part.Split('=', 2));
        var map = new Dictionary<string, string>();
        foreach (var part in fields)
            if (part.Length != 2 || !map.TryAdd(part[0], part[1]))
                throw new FormatException("Malformed or duplicate FIX field.");
        long Integer(string tag) => long.Parse(map[tag], NumberStyles.None, CultureInfo.InvariantCulture);
        return JsonSerializer.Serialize(new { tradeRef = map["17"], sourceSequence = Integer("34"),
            version = Integer("9001"), eventType = map["150"], symbol = map["55"], side = map["54"],
            quantity = Integer("32"), price = ParsePrice(map["31"]),
            currency = map["15"], account = map["1"], execTimeUtc = map["60"] });
    }
}
