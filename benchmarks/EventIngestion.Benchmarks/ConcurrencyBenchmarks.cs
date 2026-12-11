using BenchmarkDotNet.Attributes;
using EventIngestion.Core;

namespace EventIngestion.Benchmarks;

[MemoryDiagnoser]
[SimpleJob(launchCount: 1, warmupCount: 2, iterationCount: 5)]
public class ConcurrencyBenchmarks
{
    private DeviceReading[][] batches = null!;
    private ParallelOptions parallelism = null!;

    [Params(4)]
    public int Workers { get; set; }

    [Params("Shared", "Distributed", "Mixed")]
    public string Distribution { get; set; } = "";

    [GlobalSetup]
    public void Setup()
    {
        parallelism = new ParallelOptions { MaxDegreeOfParallelism = Workers };
        batches = new DeviceReading[Workers][];
        for (var worker = 0; worker < Workers; worker++)
        {
            var readings = Workload.Readings(Workload.Size / Workers, 1, shuffled: true);
            var workerDevice = $"worker-{worker}";
            for (var i = 0; i < readings.Length; i++)
            {
                var id = Distribution == "Shared" || (Distribution == "Mixed" && i % 2 == 0)
                    ? "shared" : workerDevice;
                readings[i] = readings[i] with { DeviceId = id };
            }

            batches[worker] = readings;
        }
    }

    [Benchmark]
    public int IngestWithQueries()
    {
        var engine = new AggregationService(Workload.Clock, Workload.Options);
        var accepted = 0;
        Parallel.For(0, Workers, parallelism, worker =>
        {
            var local = 0;
            var readings = batches[worker];
            for (var i = 0; i < readings.Length; i++)
            {
                var reading = readings[i];
                if (engine.TryIngest(reading))
                    local++;
                if (i % 128 == 0 && engine.Query(reading.DeviceId!) is null)
                    throw new InvalidOperationException("An active device disappeared.");
            }

            Interlocked.Add(ref accepted, local);
        });

        return accepted == Workload.Size ? accepted : throw new InvalidOperationException("Rejected benchmark input.");
    }
}
