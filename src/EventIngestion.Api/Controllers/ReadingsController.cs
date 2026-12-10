using EventIngestion.Api.Services;
using EventIngestion.Core;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Net.Http.Headers;

namespace EventIngestion.Api.Controllers;

[ApiController]
[Route("api/readings")]
public sealed class ReadingsController(ReadingIngestionService ingestion) : ControllerBase
{
    [HttpPost]
    [ProducesResponseType<IngestionResult>(StatusCodes.Status200OK)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status400BadRequest)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status413PayloadTooLarge)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status415UnsupportedMediaType)]
    public async Task<ActionResult<IngestionResult>> Post(CancellationToken cancellationToken)
    {
        if (Request.ContentLength > IngestionOptions.BodyLimitBytes)
            return Problem(statusCode: StatusCodes.Status413PayloadTooLarge, title: "Request body exceeds 32 MiB.");

        if (!MediaTypeHeaderValue.TryParse(Request.ContentType, out var contentType) ||
            !contentType.MediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase) ||
            (contentType.Charset.HasValue && !HeaderUtilities.RemoveQuotes(contentType.Charset).Equals("utf-8", StringComparison.OrdinalIgnoreCase)))
            return Problem(statusCode: StatusCodes.Status415UnsupportedMediaType, title: "Send UTF-8 application/json.");

        var outcome = await ingestion.ProcessAsync(Request.Body, cancellationToken);
        if (outcome.Error is null)
            return Ok(outcome.Counts);

        return Problem(
            statusCode: outcome.StatusCode,
            title: outcome.Error,
            extensions: new Dictionary<string, object?>
            {
                ["received"] = outcome.Counts.Received,
                ["accepted"] = outcome.Counts.Accepted,
                ["rejected"] = outcome.Counts.Rejected
            });
    }
}
