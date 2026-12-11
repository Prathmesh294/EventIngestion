using EventIngestion.Core;

namespace EventIngestion.Benchmarks;

internal static class Workload
{
    public const int Size = 10_000;
    public static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    public static readonly FixedClock Clock = new();
    public static readonly IngestionOptions Options = new();

    public static DeviceReading[] Readings(int size, int devices, bool shuffled = false)
    {
        var ids = Enumerable.Range(0, devices).Select(i => $"sensor-{i:D5}").ToArray();
        var result = new DeviceReading[size];
        for (var i = 0; i < size; i++)
        {
            var index = shuffled ? i * 7919 % size : i;
            result[i] = new(ids[i % devices], Now.AddTicks(index - size), i % 307 - 153);
        }

        return result;
    }

    public static int AddAll(AggregationService engine, DeviceReading[] readings)
    {
        var accepted = 0;
        foreach (var reading in readings)
            if (engine.TryIngest(reading))
                accepted++;

        if (accepted != readings.Length)
            throw new InvalidOperationException($"Accepted {accepted} of {readings.Length} readings.");

        return accepted;
    }

    internal sealed class FixedClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    internal sealed class ExpirationClock : TimeProvider
    {
        public DateTimeOffset Current { get; set; } = Now;
        public override DateTimeOffset GetUtcNow() => Current;
    }
}
