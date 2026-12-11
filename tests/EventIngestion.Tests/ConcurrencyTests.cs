using EventIngestion.Core;

namespace EventIngestion.Tests;

public sealed class ConcurrencyTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ParallelWritersAndReadersPreserveSnapshotsAndAllUpdates(bool sharedDevice)
    {
        const int workers = 4;
        const int writes = 1_000;
        var clock = new TestClock();
        var engine = new AggregationService(clock, new());
        using var start = new Barrier(workers + 1);
        var writers = Enumerable.Range(0, workers).Select(worker => RunOnThread(() =>
        {
            var id = sharedDevice ? "shared" : $"sensor-{worker}";
            start.SignalAndWait();
            for (var i = 0; i < writes; i++)
            {
                Assert.True(engine.TryIngest(new(id, clock.GetUtcNow(), 7)));
                if (i % 10 == 0)
                {
                    var snapshot = engine.Query(id)!;
                    Assert.InRange(snapshot.Count, 1, workers * writes);
                    Assert.Equal(7, snapshot.Min);
                    Assert.Equal(7, snapshot.Max);
                    Assert.Equal(7, snapshot.Average);
                }
            }
        })).ToArray();

        start.SignalAndWait();
        await Task.WhenAll(writers);
        Assert.Equal(sharedDevice ? 1 : workers, engine.TrackedDeviceCount);

        if (sharedDevice)
            Assert.Equal(workers * writes, engine.Query("shared")!.Count);
        else
            for (var i = 0; i < workers; i++)
                Assert.Equal(writes, engine.Query($"sensor-{i}")!.Count);
    }

    [Fact]
    public async Task IngestionRacingWithCleanupPreservesEveryNewReading()
    {
        const int rounds = 200;
        var clock = new TestClock();
        var engine = new AggregationService(clock, new());
        using var step = new Barrier(2);
        var cleanup = RunOnThread(() =>
        {
            for (var i = 0; i < rounds; i++)
            {
                step.SignalAndWait();
                engine.Cleanup();
                step.SignalAndWait();
            }
        });

        bool valid = true;
        for (var i = 0; i < rounds; i++)
        {
            var id = $"device-{i}";
            valid &= engine.TryIngest(new(id, clock.GetUtcNow().AddMinutes(-5), -1));
            clock.Advance(TimeSpan.FromTicks(1));
            step.SignalAndWait();
            valid &= engine.TryIngest(new(id, clock.GetUtcNow(), i));
            step.SignalAndWait();
            valid &= engine.Query(id) == new DeviceAggregate(id, 1, i, i, i);
        }

        await cleanup;
        Assert.True(valid);
        Assert.Equal(rounds, engine.TrackedDeviceCount);
    }

    private static Task RunOnThread(Action action) =>
        Task.Factory.StartNew(action, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
}
