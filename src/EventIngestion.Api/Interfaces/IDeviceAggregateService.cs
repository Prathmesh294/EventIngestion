using EventIngestion.Core;

namespace EventIngestion.Api.Interfaces;

public interface IDeviceAggregateService
{
    DeviceAggregate? Query(string deviceId, string? rawTarget);
}
