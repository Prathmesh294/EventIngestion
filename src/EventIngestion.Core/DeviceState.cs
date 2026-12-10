namespace EventIngestion.Core;

// All operations and retirement are protected by Gate.
internal sealed class DeviceState
{
    private readonly PriorityQueue<double, long> readings = new();
    private readonly SortedSet<double> distinctValues = new();
    private readonly Dictionary<double, int> frequencies = new();
    private double sum;
    private double compensation;

    public Lock Gate { get; } = new();
    public bool Retired { get; set; }
    public int Count => readings.Count;

    public void Add(long timestamp, double value)
    {
        readings.Enqueue(value, timestamp);
        frequencies.TryGetValue(value, out var frequency);
        frequencies[value] = frequency + 1;
        if (frequency == 0)
            distinctValues.Add(value);

        AddToSum(value);
    }

    public void Expire(long cutoff)
    {
        while (readings.TryPeek(out var value, out var timestamp) && timestamp < cutoff)
        {
            readings.Dequeue();
            AddToSum(-value);
            var frequency = frequencies[value] - 1;
            if (frequency == 0)
            {
                frequencies.Remove(value);
                distinctValues.Remove(value);
            }
            else
            {
                frequencies[value] = frequency;
            }
        }

        if (readings.Count == 0)
            sum = compensation = 0;
    }

    public void Trim()
    {
        // Leave spare capacity and only reclaim after a substantial drop.
        var capacity = readings.EnsureCapacity(0);
        if (capacity > 1024 && Count < capacity / 4)
            readings.TrimExcess();

        var valueCapacity = frequencies.EnsureCapacity(0);
        if (valueCapacity > 1024 && frequencies.Count < valueCapacity / 4)
            frequencies.TrimExcess();
    }

    public DeviceAggregate Snapshot(string id)
    {
        var min = distinctValues.Min;
        var max = distinctValues.Max;
        return new(id, Count, min, max, Math.Clamp((sum + compensation) / Count, min, max));
    }

    private void AddToSum(double value)
    {
        // Neumaier compensation also applies when expiration adds the inverse.
        var next = sum + value;
        compensation += Math.Abs(sum) >= Math.Abs(value)
            ? (sum - next) + value
            : (value - next) + sum;
        sum = next;
    }
}
