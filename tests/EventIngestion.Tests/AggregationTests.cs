using EventIngestion.Core;

namespace EventIngestion.Tests;

public sealed class AggregationTests
{
    private readonly TestClock clock = new();
    private readonly AggregationService engine;

    public AggregationTests() => engine = new(clock, new());

    [Fact]
    public void AggregatesDuplicatesAndKeepsOrdinalDeviceIdsIndependent()
    {
        foreach (var value in new[] { -4d, 0, -4, 16 })
            Assert.True(engine.TryIngest(new("sensor", clock.GetUtcNow(), value)));

        Assert.True(engine.TryIngest(new("Sensor", clock.GetUtcNow(), 10)));
        Assert.Equal(new DeviceAggregate("sensor", 4, -4, 16, 2), engine.Query("sensor"));
        Assert.Equal(new DeviceAggregate("Sensor", 1, 10, 10, 10), engine.Query("Sensor"));
        Assert.Null(engine.Query("missing"));
    }

    [Theory]
    [InlineData(double.NaN)]
    [InlineData(double.PositiveInfinity)]
    [InlineData(double.NegativeInfinity)]
    [InlineData(double.MaxValue)]
    public void RejectsUnsupportedValuesWithoutAllocatingDeviceState(double value)
    {
        Assert.False(engine.TryIngest(new("sensor", clock.GetUtcNow(), value)));
        Assert.Equal(0, engine.TrackedDeviceCount);
    }

    [Fact]
    public void CompensatesForCancellationInAverageAndExpiration()
    {
        var now = clock.GetUtcNow();
        Assert.True(engine.TryIngest(new("sensor", now.AddMinutes(-5), 1e100)));
        Assert.True(engine.TryIngest(new("sensor", now, 1)));
        Assert.True(engine.TryIngest(new("sensor", now.AddMinutes(-5), -1e100)));
        Assert.Equal(1d / 3, engine.Query("sensor")!.Average, 12);
        clock.Advance(TimeSpan.FromTicks(1));
        Assert.Equal(new DeviceAggregate("sensor", 1, 1, 1, 1), engine.Query("sensor"));
    }

    [Fact]
    public void CutoffIsInclusiveAndReadingsOutsideEitherEdgeAreRejected()
    {
        var now = clock.GetUtcNow();
        var cutoff = now.AddMinutes(-5);
        Assert.True(engine.TryIngest(new("sensor", cutoff, -1)));
        Assert.False(engine.TryIngest(new("sensor", cutoff.AddTicks(-1), 4)));
        Assert.False(engine.TryIngest(new("sensor", now.AddTicks(1), 4)));
        Assert.Equal(1, engine.Query("sensor")!.Count);

        clock.Advance(TimeSpan.FromTicks(1));
        Assert.Null(engine.Query("sensor"));
        Assert.Equal(0, engine.TrackedDeviceCount);
        Assert.True(engine.TryIngest(new("sensor", clock.GetUtcNow(), 20)));
        Assert.Equal(new DeviceAggregate("sensor", 1, 20, 20, 20), engine.Query("sensor"));
    }

    [Fact]
    public void ExpiresByTimestampAndRetainsDuplicateExtremaUntilTheirLastOccurrence()
    {
        var now = clock.GetUtcNow();
        (int SecondsAgo, double Value)[] readings = [(0, 5), (300, -10), (260, 10), (280, -10), (290, 10)];
        foreach (var (secondsAgo, value) in readings)
            Assert.True(engine.TryIngest(new("sensor", now.AddSeconds(-secondsAgo), value)));

        clock.Advance(TimeSpan.FromSeconds(11));
        Assert.Equal(new DeviceAggregate("sensor", 3, -10, 10, 5d / 3), engine.Query("sensor"));
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(new DeviceAggregate("sensor", 2, 5, 10, 7.5), engine.Query("sensor"));
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Equal(new DeviceAggregate("sensor", 1, 5, 5, 5), engine.Query("sensor"));
    }

    [Fact]
    public void ShuffledTimestampsMatchAReferenceWindow()
    {
        var random = new Random(41);
        var readings = Enumerable.Range(0, 300).Select(i => (Age: i, Value: random.Next(-100, 101)))
            .OrderBy(_ => random.Next()).ToArray();
        var now = clock.GetUtcNow();
        foreach (var (age, value) in readings)
            Assert.True(engine.TryIngest(new("sensor", now.AddSeconds(-age), value)));

        for (var elapsed = 0; elapsed <= 325; elapsed += 25)
        {
            var active = readings.Where(r => r.Age + elapsed <= 300).Select(r => r.Value).ToArray();
            var result = engine.Query("sensor");
            if (active.Length == 0)
                Assert.Null(result);
            else
            {
                Assert.NotNull(result);
                Assert.Equal(active.Length, result.Count);
                Assert.Equal(active.Min(), result.Min);
                Assert.Equal(active.Max(), result.Max);
                Assert.Equal(active.Average(), result.Average, 12);
            }

            clock.Advance(TimeSpan.FromSeconds(25));
        }
    }

    [Fact]
    public void CleanupReleasesEmptyStatesAndPreservesActiveDevices()
    {
        var now = clock.GetUtcNow();
        for (var i = 0; i < 200; i++)
            Assert.True(engine.TryIngest(new($"expired-{i}", now.AddMinutes(-5), i)));
        Assert.True(engine.TryIngest(new("active", now, 42)));

        clock.Advance(TimeSpan.FromTicks(1));
        engine.Cleanup();

        Assert.Equal(1, engine.TrackedDeviceCount);
        Assert.NotNull(engine.Query("active"));
        Assert.Null(engine.Query("expired-0"));
    }
}
