using EventIngestion.Core;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;

namespace EventIngestion.Api.Controllers;

[ApiController]
[Route("api/devices")]
public sealed class DevicesController(AggregationService aggregation) : ControllerBase
{
    [HttpGet("{deviceId}/aggregates")]
    [ProducesResponseType<DeviceAggregate>(StatusCodes.Status200OK)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status404NotFound)]
    public ActionResult<DeviceAggregate> Get(string deviceId)
    {
        var aggregate = aggregation.Query(DecodeRawDeviceId(deviceId));
        return aggregate is null
            ? Problem(statusCode: StatusCodes.Status404NotFound, title: "Device has no active readings.")
            : Ok(aggregate);
    }

    private string DecodeRawDeviceId(string routeValue)
    {
        // The routing path preserves %2F but can already have decoded %25.
        // Decode the original segment once so those IDs stay distinct.
        var path = (HttpContext.Features.Get<IHttpRequestFeature>()?.RawTarget).AsSpan();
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
