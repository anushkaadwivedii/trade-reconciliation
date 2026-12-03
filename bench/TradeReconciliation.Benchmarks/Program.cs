using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using TradeReconciliation.Platform;

BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);

[MemoryDiagnoser]
public class DomainBenchmarks
{
    private readonly IReadOnlyList<SimulatedReport> _reports = Simulator.Generate(42, 100, 0);
    private TradeEvent[] _events = [];

    [GlobalSetup]
    public void Setup() => _events = _reports.Select(x => x.Event).ToArray();

    [Benchmark]
    public TradeEvent ParseJson() => FeedAdapter.Parse(Feed.Internal, _reports[0].Payload, _reports[0].Event.ReceivedTimeUtc);

    [Benchmark]
    public IReadOnlyList<Position> ProjectPositions() => Projection.Positions(_events);
}
