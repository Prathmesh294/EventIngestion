using System.Collections.Concurrent;

namespace EventIngestion.Core;

public sealed class AggregationService(TimeProvider clock, IngestionOptions options)
{
    public const double MaximumMagnitude = 1e100;
    private const long WindowTicks = IngestionOptions.WindowMinutes * TimeSpan.TicksPerMinute;
    private readonly ConcurrentDictionary<string, DeviceState> devices = new(StringComparer.Ordinal);

    public int TrackedDeviceCount => devices.Count;

    public bool TryIngest(DeviceReading reading)
    {
        if (reading.DeviceId is not { } id || id.Length > options.MaxDeviceIdLength ||
            string.IsNullOrWhiteSpace(id) || reading.Timestamp is not { } timestamp ||
            reading.Value is not { } value || !double.IsFinite(value) || Math.Abs(value) > MaximumMagnitude)
            return false;

        var ticks = timestamp.UtcTicks;
        if (!InWindow(ticks, clock.GetUtcNow().UtcTicks))
            return false;

        while (true)
        {
            var state = devices.GetOrAdd(id, static _ => new DeviceState());
            lock (state.Gate)
            {
                if (state.Retired)
                    continue;

                var now = clock.GetUtcNow().UtcTicks;
                state.Expire(now - WindowTicks);
                if (!InWindow(ticks, now))
                {
                    if (state.Count == 0)
                        Retire(id, state);
                    return false;
                }

                state.Add(ticks, value);
                return true;
            }
        }
    }

    public DeviceAggregate? Query(string id)
    {
        while (devices.TryGetValue(id, out var state))
        {
            lock (state.Gate)
            {
                if (state.Retired)
                    continue;

                state.Expire(clock.GetUtcNow().UtcTicks - WindowTicks);
                if (state.Count != 0)
                    return state.Snapshot(id);

                Retire(id, state);
                return null;
            }
        }

        return null;
    }

    public void Cleanup(CancellationToken cancellationToken = default)
    {
        foreach (var (id, state) in devices)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (state.Gate)
            {
                if (state.Retired)
                    continue;

                state.Expire(clock.GetUtcNow().UtcTicks - WindowTicks);
                if (state.Count == 0)
                    Retire(id, state);
                else
                    state.Trim();
            }
        }
    }

    private static bool InWindow(long timestamp, long now) =>
        timestamp >= now - WindowTicks && timestamp <= now;

    private void Retire(string id, DeviceState state)
    {
        // Waiters holding this reference must retry across the dictionary boundary.
        state.Retired = true;
        devices.TryRemove(new KeyValuePair<string, DeviceState>(id, state));
    }
}
