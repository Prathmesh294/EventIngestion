namespace EventIngestion.Core;

public readonly record struct DeviceReading(string? DeviceId, DateTimeOffset? Timestamp, double? Value);

public sealed record DeviceAggregate(string DeviceId, int Count, double Min, double Max, double Average);

public readonly record struct IngestionResult(int Received, int Accepted)
{
    public int Rejected => Received - Accepted;
}
