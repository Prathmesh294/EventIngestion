namespace EventIngestion.Tests;

internal sealed class TestClock : TimeProvider
{
    internal static readonly DateTimeOffset Epoch = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private long ticks = Epoch.UtcTicks;

    public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref ticks), TimeSpan.Zero);

    public void Advance(TimeSpan interval) => Interlocked.Add(ref ticks, interval.Ticks);
}
