using System.Diagnostics;
using System.Net.Http.Json;
using System.Text.Json;
using EventIngestion.Core;

if (args.Length < 3 || !int.TryParse(args[1], out var count) || count is < 1 or > IngestionOptions.MaximumBatchSize)
    return Usage();

var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);

if (args is ["generate", _, var output])
{
    await using var file = File.Create(output);
    await JsonSerializer.SerializeAsync(file, Generate(count, "sensor"), json);
    Console.WriteLine($"Wrote {count:N0} readings to {output}");
    return 0;
}

if (args is not ["load", _, var address, var workerArgument, var requestArgument] ||
    !Uri.TryCreate(address, UriKind.Absolute, out var baseUri) || baseUri.Scheme is not ("http" or "https") ||
    !int.TryParse(workerArgument, out var workers) || workers is < 1 or > 128 ||
    !int.TryParse(requestArgument, out var requests) || requests < 1)
    return Usage();

using var client = new HttpClient { BaseAddress = baseUri };
var started = Stopwatch.GetTimestamp();
var totals = await Task.WhenAll(Enumerable.Range(0, workers).Select(RunWorker));
var elapsed = Stopwatch.GetElapsedTime(started);
var accepted = totals.Sum();
var sent = (long)count * workers * requests;
Console.WriteLine($"Accepted {accepted:N0}/{sent:N0} readings in {elapsed.TotalSeconds:F3}s ({accepted / elapsed.TotalSeconds:N0} readings/s).");
return accepted == sent ? 0 : 1;

async Task<long> RunWorker(int worker)
{
    long accepted = 0;
    for (var i = 0; i < requests; i++)
    {
        using var response = await client.PostAsJsonAsync("/api/readings", Generate(count, $"worker-{worker}"), json);
        response.EnsureSuccessStatusCode();
        accepted += (await response.Content.ReadFromJsonAsync<IngestionResult>(json)).Accepted;
    }

    return accepted;
}

static IEnumerable<DeviceReading> Generate(int count, string prefix)
{
    var now = DateTimeOffset.UtcNow;
    var ids = Enumerable.Range(0, Math.Min(count, 10_000)).Select(i => $"{prefix}-{i:D5}").ToArray();
    for (var i = 0; i < count; i++)
        yield return new(ids[i % ids.Length], now.AddSeconds(-(i * 37 % 120)), i % 21 - 10);
}

static int Usage()
{
    Console.Error.WriteLine("Usage: generate <count 1..50000> <file> | load <batch-size> <base-url> <workers 1..128> <requests-per-worker>");
    return 2;
}
