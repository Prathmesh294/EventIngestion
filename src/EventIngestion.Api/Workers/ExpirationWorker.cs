using EventIngestion.Core;

namespace EventIngestion.Api.Workers;

internal sealed class ExpirationWorker(
    AggregationService aggregation,
    IngestionOptions options,
    TimeProvider clock) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(options.CleanupIntervalSeconds), clock);
        while (await timer.WaitForNextTickAsync(stoppingToken))
            aggregation.Cleanup(stoppingToken);
    }
}
