namespace EventIngestion.Core;

public sealed class IngestionOptions
{
    public const int WindowMinutes = 5;
    public const int MaximumBatchSize = 50_000;
    public const long BodyLimitBytes = 32 * 1024 * 1024;

    public int MaxBatchSize { get; init; } = MaximumBatchSize;
    public int MaxDeviceIdLength { get; init; } = 128;
    public int CleanupIntervalSeconds { get; init; } = 10;
}
