using EventIngestion.Api.Interfaces;
using EventIngestion.Core;
using Microsoft.AspNetCore.Mvc;

namespace EventIngestion.Api.Controllers;

[ApiController]
[Route("api/readings")]
public sealed class ReadingsController(IReadingIngestionService ingestion) : ControllerBase
{
    [HttpPost]
    [ProducesResponseType<IngestionResult>(StatusCodes.Status200OK)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status400BadRequest)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status413PayloadTooLarge)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status415UnsupportedMediaType)]
    public async Task<ActionResult<IngestionResult>> Post(CancellationToken cancellationToken)
    {
        var outcome = await ingestion.IngestAsync(
            Request.Body, Request.ContentType, Request.ContentLength, cancellationToken);
        if (outcome.Error is null)
            return Ok(outcome.Counts);

        return Problem(
            statusCode: outcome.StatusCode,
            title: outcome.Error,
            extensions: outcome.IncludeCounts ? new Dictionary<string, object?>
            {
                ["received"] = outcome.Counts.Received,
                ["accepted"] = outcome.Counts.Accepted,
                ["rejected"] = outcome.Counts.Rejected
            } : null);
    }
}
