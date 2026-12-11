using BenchmarkDotNet.Attributes;
using EventIngestion.Core;

namespace EventIngestion.Benchmarks;

[MemoryDiagnoser]
[SimpleJob(launchCount: 1, warmupCount: 2, iterationCount: 5)]
public class AggregationBenchmarks
{
    private DeviceReading[] single = null!;
    private DeviceReading[] distributed = null!;
    private DeviceReading[] shuffled = null!;
    private AggregationService queryEngine = null!;
    private AggregationService expirationEngine = null!;

    [GlobalSetup]
    public void Setup()
    {
        single = Workload.Readings(Workload.Size, 1);
        distributed = Workload.Readings(Workload.Size, 1_000);
        shuffled = Workload.Readings(Workload.Size, 1, shuffled: true);
        queryEngine = new(Workload.Clock, Workload.Options);
        Workload.AddAll(queryEngine, single);
    }

    [Benchmark]
    public int InsertSingleDevice() => Workload.AddAll(new(Workload.Clock, Workload.Options), single);

    [Benchmark]
    public int InsertDistributed() => Workload.AddAll(new(Workload.Clock, Workload.Options), distributed);

    [Benchmark]
    public int InsertOutOfOrder() => Workload.AddAll(new(Workload.Clock, Workload.Options), shuffled);

    [IterationSetup(Target = nameof(ExpireAll))]
    public void SetUpExpiration()
    {
        var clock = new Workload.ExpirationClock();
        expirationEngine = new(clock, Workload.Options);
        Workload.AddAll(expirationEngine, shuffled);
        clock.Current = Workload.Now.AddMinutes(5);
    }

    [Benchmark]
    public int ExpireAll()
    {
        expirationEngine.Cleanup();
        return expirationEngine.TrackedDeviceCount == 0
            ? Workload.Size
            : throw new InvalidOperationException("Expiration left a device active.");
    }

    [Benchmark(OperationsPerInvoke = Workload.Size)]
    public long QueryActiveDevice()
    {
        long count = 0;
        for (var i = 0; i < Workload.Size; i++)
            count += queryEngine.Query("sensor-00000")!.Count;

        return count;
    }
}
