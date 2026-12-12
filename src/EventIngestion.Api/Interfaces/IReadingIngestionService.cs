using EventIngestion.Api.Services;

namespace EventIngestion.Api.Interfaces;

public interface IReadingIngestionService
{
    Task<BatchOutcome> IngestAsync(Stream body, string? contentType, long? contentLength,
        CancellationToken cancellationToken);
}
