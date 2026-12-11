# Benchmark results

Measured on 11 December 2026 on Windows 11 25H2, an Intel Core i5-13420H (8 physical cores, 12 logical processors) and approximately 15.6 GiB of OS-visible RAM. The out-of-process BenchmarkDotNet 0.15.8 runs used Release, SDK 10.0.405, .NET 10.0.16 x64 RyuJIT and concurrent workstation GC. Each case used one launch, two warmup iterations and five measurement iterations. BenchmarkDotNet can exclude outliers. Error is the half-width of its 99.9% confidence interval. Gen columns are collections per 1,000 operations as reported by BenchmarkDotNet. A dash denotes an omitted collection count.

```powershell
dotnet run -c Release --project benchmarks/EventIngestion.Benchmarks -- --filter '*'
```

Raw reports are available for [JSON ingestion](results/ingestion.csv), [core aggregation](results/aggregation.csv) and [concurrent aggregation](results/concurrency.csv).

## JSON deserialization and aggregation

One caller per benchmark. JSON bytes are generated before measurement, across 1,000 devices, with shuffled timestamps and repeated values. Both paths use the same converter, options and core engine with fresh state for each invocation. The streaming benchmark runs the production ingestion service over a memory stream. The baseline parses a full list before inserting readings. Both verify the accepted count. The timed operations include allocations for building device state and exclude payload generation, HTTP and logging output.

| Method | Batch | Mean (µs) | Error (µs) | StdDev (µs) | Allocated (KiB) | Gen0 / Gen1 / Gen2 | Accepted per second |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| Complete list | 1,000 | 484.7 | 63.98 | 9.9 | 898.16 | 146.4844 / 86.9141 / — | 2.06 M |
| Streaming | 1,000 | 517.7 | 37.87 | 5.86 | 826.89 | 134.7656 / 79.1016 / — | 1.93 M |
| Complete list | 10,000 | 5,950.2 | 465.51 | 72.04 | 4,363.54 | 875.0000 / 773.4375 / 359.3750 | 1.68 M |
| Streaming | 10,000 | 5,026 | 997.72 | 259.11 | 2,850.44 | 460.9375 / 390.6250 / — | 1.99 M |
| Complete list | 50,000 | 45,026.3 | 25,506.56 | 6,623.97 | 17,825.81 | 2583.3333 / 1666.6667 / 750.0000 | 1.11 M |
| Streaming | 50,000 | 38,959.9 | 7,810.56 | 1,208.69 | 11,696.99 | 2363.6364 / 1545.4545 / 454.5455 | 1.28 M |

Streaming allocated about 8%, 35% and 34% less across the three batch sizes. At 1,000 readings it took about 7% longer by mean, where the incremental serializer and async-enumeration overhead may account for part of the difference. At 10,000 and 50,000 the streaming means were lower, although the 50,000-element baseline varied substantially. The smaller retained input collection is the main architectural benefit. Concurrent HTTP and steady-state memory require separate measurement.

## Core aggregation

Single caller. Inserts include constructing a fresh engine and storing 10,000 accepted observations. Distributed inserts use 1,000 devices. Single-device inserts use one device with ordered timestamps except in the shuffled case. Expiration preloads 10,000 out-of-order observations outside the timed operation, advances the clock and measures cleanup. Query reads one preloaded device with 10,000 current readings and reports a single snapshot operation.

| Operation | Mean | Error | StdDev | Allocated bytes | Gen0 / Gen1 / Gen2 | Work per second |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| Insert, single device | 351.17 µs | 95.85 µs | 24.89 µs | 563,160 | 134.7656 / 110.8398 / 105.4688 | 28.48 M readings |
| Insert, 1,000 devices | 2,227.99 µs | 1,375.06 µs | 357.10 µs | 2,413,280 | 382.8125 / 310.5469 / — | 4.49 M readings |
| Insert, shuffled single device | 361.55 µs | 80.94 µs | 12.53 µs | 563,059 | 138.6719 / 116.2109 / 107.4219 | 27.66 M readings |
| Expire all readings | 4,183.52 µs | 428.89 µs | 111.38 µs | 64 | — / — / — | 2.39 M expired readings |
| Query populated device | 26.80 ns | 4.71 ns | 1.22 ns | 56 | 0.0089 / — / — | 37.31 M queries |

Fresh distributed state cost more allocations than fresh single-device state. Expiration removes entries from the heap and the value indexes, and a burst of simultaneous expirations can affect a request that encounters that backlog. The expiration case used one invocation per iteration and produced short measurement iterations, so treat it as an indicative cost. The query benchmark uses a fixed clock and has no expiration or HTTP overhead.

## Concurrent core ingestion

Four parallel workers process 10,000 total readings per invocation and query after every 128th iteration, starting at zero. Distributed uses four devices with one per worker. Shared uses one device. Mixed sends half of each worker's readings to the common device and half to that worker's own device. Allocations include the fresh engine, parallel work and snapshot objects.

| Distribution | Mean (µs) | Error (µs) | StdDev (µs) | Allocated (KiB) | Gen0 / Gen1 / Gen2 | Accepted per second |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| Distributed | 190.4 | 80.56 | 12.47 | 665.84 | 125.7324 / 76.9043 / — | 52.52 M |
| Mixed | 914.5 | 61.31 | 15.92 | 702.57 | 123.0469 / 82.0313 / 41.0156 | 10.93 M |
| Shared | 912.1 | 621.63 | 161.44 | 557.08 | 367.1875 / 367.1875 / 103.5156 | 10.96 M |

The distributed workload spreads updates across independent locks. A single hot device serializes updates, and even the mixed workload spends time on its common device. The confidence intervals and the small worker count limit how far these measurements can be extrapolated.

## Kestrel loopback

On the same machine, the sample load client sent 20 HTTP requests with 2,500 readings each, four concurrent workers and 10,000 device IDs across those workers. The API was already running and had processed a separate smoke-test batch. All 50,000 load readings were accepted in 0.412 seconds, at 121,401 readings per second using the client's unrounded elapsed time. The timing covers client generation and serialization, HTTP transport, request parsing, aggregation and response parsing. This is one local run without allocation or per-request latency measurements.

```powershell
dotnet run -c Release --no-build --project samples/SampleDataGenerator -- load 2500 http://localhost:5080 4 5
```

Live checks also verified a separate 50,000-element POST, the resulting aggregate, two distinct percent-encoded identifiers and HTTP 413 for a chunked request exceeding 32 MiB. The throughput figures use accepted readings divided by elapsed seconds. The expiry and query rows use their respective completed operations.
