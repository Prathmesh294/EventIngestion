using System.Text.Json;
using BenchmarkDotNet.Attributes;
using EventIngestion.Api.Services;
using EventIngestion.Core;
using Microsoft.Extensions.Logging.Abstractions;

namespace EventIngestion.Benchmarks;

[MemoryDiagnoser]
[SimpleJob(launchCount: 1, warmupCount: 2, iterationCount: 5)]
public class IngestionBenchmarks
{
    private byte[] payload = null!;

    [Params(1_000, 10_000, 50_000)]
    public int BatchSize { get; set; }

    [GlobalSetup]
    public void Setup() =>
        payload = JsonSerializer.SerializeToUtf8Bytes(
            Workload.Readings(BatchSize, 1_000, shuffled: true), new JsonSerializerOptions(JsonSerializerDefaults.Web));

    [Benchmark(Baseline = true)]
    public int CompleteList()
    {
        var engine = new AggregationService(Workload.Clock, Workload.Options);
        using var body = new MemoryStream(payload, writable: false);
        var readings = JsonSerializer.Deserialize<List<DeviceReading>>(body, ReadingIngestionService.JsonOptions)!;
        var count = 0;
        foreach (var reading in readings)
            if (engine.TryIngest(reading))
                count++;

        return Verify(count);
    }

    [Benchmark]
    public async Task<int> Streaming()
    {
        var engine = new AggregationService(Workload.Clock, Workload.Options);
        var service = new ReadingIngestionService(engine, Workload.Options, NullLogger<ReadingIngestionService>.Instance);
        using var body = new MemoryStream(payload, writable: false);
        return Verify((await service.ProcessAsync(body)).Counts.Accepted);
    }

    private int Verify(int count) => count == BatchSize
        ? count
        : throw new InvalidOperationException($"Accepted {count} of {BatchSize} readings.");
}
