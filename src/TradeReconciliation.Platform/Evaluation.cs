using System.Text;
using System.Text.Json;
using TradeReconciliation.Platform;

namespace TradeReconciliation.Runtime;

public static class Evaluation
{
    public static async Task RunAsync(Store store, string input, string output, CancellationToken token)
    {
        var truth = (await File.ReadAllLinesAsync(Path.Combine(input, "ground_truth.jsonl"), token))
            .Select(line => JsonSerializer.Deserialize<TradeEvent>(line)!).ToArray();
        var tradeRefs = truth.Select(x => x.TradeRef).ToHashSet();
        var faults = (await File.ReadAllLinesAsync(Path.Combine(input, "injected_faults.jsonl"), token))
            .Select(line => JsonDocument.Parse(line)).ToArray();
        try
        {
            var expected = faults.Where(x => x.RootElement.GetProperty("type").GetString() == "QUANTITY_MISMATCH")
                .Select(x => $"{x.RootElement.GetProperty("TradeRef").GetString()}:{(Feed)x.RootElement.GetProperty("Source").GetInt32()}")
                .ToHashSet();
            var breaks = (await store.BreaksAsync(token)).Where(x => tradeRefs.Contains(x.TradeRef)).ToArray();
            var observed = breaks.Where(x => x.Type == "QUANTITY_MISMATCH").Select(x => $"{x.TradeRef}:{x.Source}").ToHashSet();
            var hits = observed.Intersect(expected).Count();
            var missed = expected.Except(observed).ToArray();
            var falsePositives = observed.Except(expected).ToArray();
            var actualPositions = Projection.Positions((await store.EventsAsync(token)).Where(x => tradeRefs.Contains(x.TradeRef)));
            var expectedPositions = Projection.Positions(truth);
            var positionsMatch = JsonSerializer.Serialize(actualPositions) == JsonSerializer.Serialize(expectedPositions);
            var latency = (await store.LatenciesAsync(token)).Order().ToArray();
            double Percentile(double p) => latency.Length == 0 ? 0 : latency[(int)Math.Ceiling(p * latency.Length) - 1];
            var report = new StringBuilder("# Reconciliation evaluation\n\n")
                .AppendLine($"Generated on {DateTimeOffset.UtcNow:O}. Runtime: {System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription}.")
                .AppendLine($"OS: {System.Runtime.InteropServices.RuntimeInformation.OSDescription}. Architecture: {System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture}.")
                .AppendLine($"Input: {input}. Command: evaluate --input {input} --output {output}.\n")
                .AppendLine("| Break type | Expected | Observed | True positives | Precision | Recall |")
                .AppendLine("| --- | ---: | ---: | ---: | ---: | ---: |")
                .AppendLine(FormattableString.Invariant($"| Quantity mismatch | {expected.Count} | {observed.Count} | {hits} | {(observed.Count == 0 ? 1m : (decimal)hits / observed.Count):F3} | {(expected.Count == 0 ? 1m : (decimal)hits / expected.Count):F3} |"))
                .AppendLine(FormattableString.Invariant($"\nLatency over {latency.Length} stored samples, raw publication to database commit (ms): p50={Percentile(.50):F2}, p95={Percentile(.95):F2}, p99={Percentile(.99):F2}."))
                .AppendLine($"\nPositions match ground truth: {positionsMatch}.")
                .AppendLine($"\nMisses: {string.Join(", ", missed)}.")
                .AppendLine($"\nFalse positives: {string.Join(", ", falsePositives)}.")
                .AppendLine("\nThe seeded simulator currently injects quantity mismatches followed by corrections. An out-of-order correction can arrive before the mismatched version, so a final-state reconciler may never observe that transient break.");
            Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(output))!);
            await File.WriteAllTextAsync(output, report.ToString(), token);
            if (!positionsMatch) throw new InvalidOperationException("Projected positions differ from ground truth.");
        }
        finally { foreach (var fault in faults) fault.Dispose(); }
    }
}
