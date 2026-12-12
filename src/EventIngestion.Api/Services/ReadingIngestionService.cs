using EventIngestion.Api.Interfaces;
using Microsoft.Net.Http.Headers;
using System.Diagnostics;
using System.Text.Json;
using EventIngestion.Api.Serialization;
using EventIngestion.Core;

namespace EventIngestion.Api.Services;

public sealed partial class ReadingIngestionService : IReadingIngestionService
{
    private readonly AggregationService aggregation;
    private readonly IngestionOptions options;
    private readonly ILogger<ReadingIngestionService> logger;

    public ReadingIngestionService(
        AggregationService aggregation,
        IngestionOptions options,
        ILogger<ReadingIngestionService> logger)
    {
        this.aggregation = aggregation;
        this.options = options;
        this.logger = logger;
    }

    internal static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        MaxDepth = 16,
        Converters = { new ReadingConverter() }
    };

    public Task<BatchOutcome> IngestAsync(Stream body, string? contentType, long? contentLength,
        CancellationToken cancellationToken)
    {
        if (contentLength > IngestionOptions.BodyLimitBytes)
            return Task.FromResult(new BatchOutcome(default, StatusCodes.Status413PayloadTooLarge,
                "Request body exceeds 32 MiB.", IncludeCounts: false));

        if (!MediaTypeHeaderValue.TryParse(contentType, out var mediaType) ||
            !mediaType.MediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase) ||
            (mediaType.Charset.HasValue && !HeaderUtilities.RemoveQuotes(mediaType.Charset).Equals("utf-8", StringComparison.OrdinalIgnoreCase)))
            return Task.FromResult(new BatchOutcome(default, StatusCodes.Status415UnsupportedMediaType,
                "Send UTF-8 application/json.", IncludeCounts: false));

        return ProcessAsync(body, cancellationToken);
    }

    public async Task<BatchOutcome> ProcessAsync(Stream body, CancellationToken cancellationToken = default)
    {
        var started = Stopwatch.GetTimestamp();
        var received = 0;
        var accepted = 0;
        var status = StatusCodes.Status200OK;
        try
        {
            await foreach (var reading in JsonSerializer.DeserializeAsyncEnumerable<DeviceReading>(
                new JsonArrayStream(body), JsonOptions, cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                received++;
                if (received > options.MaxBatchSize)
                {
                    status = StatusCodes.Status400BadRequest;
                    return new(new(received, accepted), status,
                        $"Batch exceeds the limit of {options.MaxBatchSize} elements.");
                }

                if (aggregation.TryIngest(reading))
                    accepted++;
            }

            return new(new(received, accepted), status);
        }
        catch (JsonException)
        {
            status = StatusCodes.Status400BadRequest;
            return new(new(received, accepted), status, "Expected a well-formed JSON array.");
        }
        catch (BadHttpRequestException exception) when (exception.StatusCode == StatusCodes.Status413PayloadTooLarge)
        {
            status = exception.StatusCode;
            return new(new(received, accepted), status, "Request body exceeds 32 MiB.");
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            status = StatusCodes.Status499ClientClosedRequest;
            throw;
        }
        catch
        {
            status = StatusCodes.Status500InternalServerError;
            throw;
        }
        finally
        {
            LogBatch(logger, status, received, accepted, received - accepted,
                Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }
    }

    [LoggerMessage(Level = LogLevel.Debug,
        Message = "Ingestion finished with status {StatusCode}. Received {Received}, accepted {Accepted}, rejected {Rejected} in {ElapsedMs} ms.")]
    private static partial void LogBatch(ILogger logger, int statusCode, int received, int accepted, int rejected, double elapsedMs);
}

public readonly record struct BatchOutcome(IngestionResult Counts, int StatusCode,
    string? Error = null, bool IncludeCounts = true);
