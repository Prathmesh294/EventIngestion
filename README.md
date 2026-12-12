# EventIngestion

EventIngestion is a .NET 10 HTTP service for a simulated fleet of approximately 10,000 IoT devices. It accepts large batches and serves per-device count, minimum, maximum and average over an exact five-minute event-time window. All state lives in one process.

## Build and run

Open PowerShell in the repository root, where `EventIngestion.sln` and `EventIngestion.Runner.csproj` are located. Check that the .NET 10 SDK is available, then start the API:

```powershell
dotnet --version
dotnet run
```

Keep this terminal open. Once the console shows `Now listening on: http://localhost:5080`, open [Swagger UI](http://localhost:5080/swagger) to explore and try the endpoints. The [OpenAPI document](http://localhost:5080/openapi/v1.json) is also available directly.

To launch the API project directly from the repository root, you can also run `dotnet run --project src/EventIngestion.Api -- --urls http://localhost:5080`.

For a Release build and the full test suite, select the solution explicitly:

```powershell
dotnet restore EventIngestion.sln
dotnet build EventIngestion.sln -c Release --no-restore
dotnet test EventIngestion.sln -c Release --no-build
```

## API

| Method and path | Behavior |
| --- | --- |
| `POST /api/readings` | Streams a UTF-8 JSON array of up to 50,000 elements. HTTP 200 includes `received`, `accepted` and `rejected`, including for an empty array. |
| `GET /api/devices/{deviceId}/aggregates` | Returns the current count, minimum, maximum and average. Returns HTTP 404 when the device has no active observations. Percent-encode the device ID as one path segment. |

Each reading has a case-sensitive `deviceId`, an ISO-8601 `timestamp` with an explicit UTC offset or `Z`, and a JSON number `value`.

### POST readings

Paste this block into a second PowerShell terminal. It generates two current UTC timestamps, then sends the JSON array to the API.

```powershell
$now = [DateTime]::UtcNow
$readings = @(
    @{ deviceId = 'sensor-0042'; timestamp = $now.AddSeconds(-2).ToString('o'); value = 21.5 }
    @{ deviceId = 'sensor-0042'; timestamp = $now.AddSeconds(-1).ToString('o'); value = 24.5 }
)
ConvertTo-Json -InputObject $readings -Compress |
    curl.exe --silent --show-error --fail-with-body -H "Content-Type: application/json" --data-binary '@-' http://localhost:5080/api/readings
```

Expected response for the batch:

```json
{"received":2,"accepted":2,"rejected":0}
```

### GET device aggregates

Run this within five minutes of the POST:

```powershell
curl.exe --silent --show-error --fail-with-body http://localhost:5080/api/devices/sensor-0042/aggregates
```

Expected response if the device has no other active readings:

```json
{"deviceId":"sensor-0042","count":2,"min":21.5,"max":24.5,"average":23}
```

The window includes both boundaries, from current UTC time minus five minutes through current UTC time. The service accepts duplicate observations, out-of-order timestamps inside the window, and finite values from −1e100 to 1e100. Semantic errors count as rejected elements and processing continues. IDs must contain a non-whitespace character and fit within 128 UTF-16 code units by default.

Malformed JSON, invalid document shape and excess elements return HTTP 400 with ProblemDetails and progress counts. For a count violation, `received` includes the first excess element and that element counts as rejected. For parse failures, counts reflect elements delivered by the serializer before it reported the failure. Body-size violations use HTTP 413, and unsupported media types use HTTP 415. A request can commit a prefix before an error or disconnection. Retrying it can add duplicates.

## Samples

Use VS Code REST Client for the dynamic examples in [samples/requests.http](samples/requests.http). From another terminal while the API is running:

```powershell
dotnet run -c Release --project samples/SampleDataGenerator -- generate 1000 readings.json
curl.exe --fail-with-body -H "Content-Type: application/json" --data-binary "@readings.json" http://localhost:5080/api/readings
dotnet run -c Release --project samples/SampleDataGenerator -- load 10000 http://localhost:5080 4 3
```

The generator supports any batch size from 1 to 50,000. Submit a generated file within three minutes to keep all of its timestamps in the window. Load mode generates current timestamps for each request and reports accepted readings per second.

## Structure

| Path | Responsibility |
| --- | --- |
| `src/EventIngestion.Api` | ASP.NET Core controllers, streaming System.Text.Json, OpenAPI, dependency injection and periodic cleanup |
| `src/EventIngestion.Core` | Per-device state, clock-based expiration and thread-safe aggregation |
| `tests/EventIngestion.Tests` | xUnit core, concurrency and HTTP integration tests |
| `benchmarks/EventIngestion.Benchmarks` | BenchmarkDotNet JSON, core and concurrent workloads |
| `samples` | Manual HTTP requests, data generator and loopback load client |

The core uses an ordinal `ConcurrentDictionary`, a timestamp `PriorityQueue`, a value frequency dictionary, an ordered set and a `System.Threading.Lock` per device. Queries expire old data under the same lock used by writers. A background service retires empty states and reclaims excess collection capacity.

## Benchmarks and limitations

```powershell
dotnet run -c Release --project benchmarks/EventIngestion.Benchmarks -- --filter '*'
```

At 50,000 readings, streaming JSON averaged 39.0 ms and allocated 11.42 MiB per batch, versus 45.0 ms and 17.41 MiB for the full-list baseline. A separate four-worker Kestrel loopback run accepted 121,401 readings per second. See [BENCHMARKS.md](docs/BENCHMARKS.md) for all measurements and test conditions. See [DESIGN.md](docs/DESIGN.md) for invariants, complexity and tradeoffs.

The default body limit is 32 MiB and JSON depth is 16. The application retains all active observations, so peak memory depends on accepted event rate and active device cardinality. Restarting clears all readings. The running average has floating-point precision limits. A large backwards UTC clock adjustment can affect event-time results until the clock catches up.

Edit the `Ingestion` section in `src/EventIngestion.Api/appsettings.json` or use environment variables such as `Ingestion__CleanupIntervalSeconds`. The five-minute window is fixed. The default cleanup cadence is 10 seconds.
