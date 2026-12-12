using EventIngestion.Api.Interfaces;
using EventIngestion.Core;

namespace EventIngestion.Api.Services;

public sealed class DeviceAggregateService(AggregationService aggregation) : IDeviceAggregateService
{
    public DeviceAggregate? Query(string deviceId, string? rawTarget) =>
        aggregation.Query(DecodeRawDeviceId(deviceId, rawTarget));

    private static string DecodeRawDeviceId(string routeValue, string? rawTarget)
    {
        // The routing path preserves %2F but can already have decoded %25.
        // Decode the original segment once so those IDs stay distinct.
        var path = rawTarget.AsSpan();
        var query = path.IndexOf('?');
        if (query >= 0)
            path = path[..query];

        path = path.TrimEnd('/');
        var end = path.LastIndexOf('/');
        if (end <= 0)
            return routeValue;

        var prefix = path[..end];
        var segment = prefix[(prefix.LastIndexOf('/') + 1)..];
        return segment.Contains('%') ? Uri.UnescapeDataString(segment.ToString()) : routeValue;
    }
}
