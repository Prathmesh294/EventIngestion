using EventIngestion.Api.Interfaces;
using EventIngestion.Core;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;

namespace EventIngestion.Api.Controllers;

[ApiController]
[Route("api/devices")]
public sealed class DevicesController(IDeviceAggregateService aggregates) : ControllerBase
{
    [HttpGet("{deviceId}/aggregates")]
    [ProducesResponseType<DeviceAggregate>(StatusCodes.Status200OK)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status404NotFound)]
    public ActionResult<DeviceAggregate> Get(string deviceId)
    {
        var rawTarget = HttpContext.Features.Get<IHttpRequestFeature>()?.RawTarget;
        var aggregate = aggregates.Query(deviceId, rawTarget);
        return aggregate is null
            ? Problem(statusCode: StatusCodes.Status404NotFound, title: "Device has no active readings.")
            : Ok(aggregate);
    }
}
