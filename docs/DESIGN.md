# EventIngestion design

## Architecture

The API accepts device readings over HTTP and serves immutable aggregate snapshots. The streaming ingestion service turns one delivered JSON element at a time into a compact reading model, applies the count limit and delegates semantic validation to the singleton aggregation engine. The core has no ASP.NET Core dependencies. The hosted expiration worker uses a cancellable `PeriodicTimer` and shares the same engine as the controllers. xUnit tests cover deterministic expiration, contention, and the HTTP contract. BenchmarkDotNet drives isolated JSON, core and concurrent workloads with generated readings.

```mermaid
flowchart LR
    Client --> Controllers
    Controllers -->|POST body| Stream[Streaming ingestion service]
    Stream --> Engine[Singleton aggregation engine]
    Controllers -->|GET snapshot| Engine
    Worker[Expiration worker] --> Engine
    Engine --> Map[Ordinal concurrent device map]
    Map --> Device[Per-device lock and aggregate state]
    Clock[TimeProvider] --> Engine
    Clock --> Worker
```

## Data structures

The ordinal concurrent dictionary locates or creates the device state. Each state owns a min-heap with UTC ticks as the priority and the reading value as the element. Equal timestamps can expire in either order. A FIFO queue would retain expired observations behind newer ones when messages arrive out of order.

A frequency dictionary counts equal values. A sorted set stores each distinct value once. A value enters the set when its frequency changes from zero to one and leaves when its last occurrence expires. The heap count is the running count. A Neumaier compensated running sum handles insertions and signed removals, with a reset when the state empties. The reported mean is clamped to the active extrema to eliminate rounding excursions beyond the observed range. The supported magnitude avoids overflow for any practical active count. Severe cancellation and long-lived sums still have floating-point error.

A value heap for each extremum would require tracking stale entries or coordinated deletion. The set and frequency map provide predictable removal and bounded live entries. Fixed buckets reduce state at the cost of exact cutoff behavior unless the boundary bucket also retains individual observations.

## Concurrency and windowing

The dictionary protects mapping operations. A `System.Threading.Lock` protects each state's heap, frequencies, sorted set, sum and retirement flag. Ingestion validates the event time again inside the lock because a timestamp may age out while waiting. The committed update linearizes inside the lock after all structures have been updated. A query takes the same lock, samples time, drains expired entries and constructs an immutable snapshot. A query that finds no dictionary entry linearizes at that lookup.

Cleanup, query and ingestion expire entries with timestamps strictly below the cutoff. This includes readings exactly five minutes old and treats future readings as invalid. Timestamps with offsets are compared by UTC ticks. The clock is sampled per device operation. The design assumes UTC progresses without a large backwards adjustment. A backwards jump can make previously accepted readings appear future-dated, and expired history has already been released.

An empty state is marked retired and removed by exact key/value match while its lock is held. A writer or reader that obtained that reference before retirement sees the flag under the lock and retries lookup. Cleanup skips retired references. A single operation holds at most one device lock, and dictionary factories never acquire a device lock. No HTTP reads, serialization or awaiting take place inside device locks. Same-device operations serialize while distributed work can proceed across cores. A global lock would add contention even between unrelated devices.

## Memory and request processing

System.Text.Json reads directly from the request stream through a root-checking wrapper. The reusable options limit depth to 16, and a per-element converter handles semantic errors without constructing a JSON document. The converter permits unknown properties and uses the last occurrence of a repeated field, with exact JSON property names. A syntactically invalid element or excessive depth aborts the batch. The serializer may parse ahead within a buffer, so an error can prevent some earlier elements in that buffer from being delivered. Counts represent processed elements plus the first excess element if the count limit is reached. A rejected reading never creates a device state if it fails the initial validation.

Streaming avoids a full input collection. Serializer buffers can grow to accommodate a large element within the transport limit, and strings still allocate. The heap stores a double and UTC ticks per observation, with the device ID held at the device level. Expiration runs on reads, writes and the periodic worker. Retiring empty states lets their buffers become collectible. For active states, the worker trims the heap and frequency map when capacity exceeds 1,024 and utilization drops below 25%. Trimming can copy entries while holding the device lock, so it runs on the cleanup path. Exact retention bounds the age of live events under normal clock progression. Instantaneous event rate and device cardinality determine peak memory. There is no configured fleet quota. The design uses standard .NET collections and skips custom pooling and unsafe code.

## Complexity and performance

Let `n` be active readings for one device, `k` its distinct values and `e` the number expired in an operation. Heap and dictionary growth can copy backing storage.

| Operation | Cost |
| --- | --- |
| Device lookup | Expected O(1) in device count, plus hashing the bounded ID. A pathological hash chain can make lookup linear. |
| Insert without expiration | Amortized O(log n + log k). Existing values skip the set insertion. Individual resizes can take O(n) or O(k). |
| Peek at oldest timestamp | O(1). |
| Expire `e` readings | Expected O(e × (1 + log n + log k)), including ordered-set removal for values whose frequency reaches zero. Hash collisions can degrade dictionary operations. |
| Retrieve min and max | O(log k) by traversing the balanced set to its two extremes. |
| Read count and average | O(1). |
| Query | Expected lookup plus O(1 + log k) for a populated window, with expiration added when needed. |
| Space | O(n + k) live entries per device, plus retained collection capacity, one state and one bounded identifier per device. |

The concurrent benchmark measures lock contention and periodic query work together. JSON benchmarks compare streaming and full-list parsing with the same converter and fresh aggregation state. See [BENCHMARKS.md](BENCHMARKS.md) for results and interpretation.

## Assumptions and limitations

The assessment requires the in-memory, exact window, incremental HTTP ingestion and concurrent aggregate queries. The brief supplies handling choices for invalid elements, inclusive cutoff boundaries, duplicate observations, future timestamps and non-atomic batches. The implementation uses simulated producers, ordinal device IDs, explicit timestamp offsets, magnitude-limited finite numbers and HTTP ProblemDetails for request failures. It treats malformed JSON as a request failure and keeps already committed observations. Clients can resubmit partial requests, with duplicate observations as a consequence. Request and collection overhead depend on payload shape, active cardinality and event rate. There is no durable storage or recovery across restarts.

## Future scaling

Partition by device ID and route each ID consistently to one aggregation owner. A partitioned broker such as Kafka could buffer bursts, allow backpressure, and replay events after failures. Partitioned workers could checkpoint state to an external store and use event-time watermarks to define how late arrivals affect published snapshots. Durable producer IDs or offsets would help deduplicate replays. Operational metrics should track partition lag, hot devices, late arrivals, memory and snapshot latency before choosing shard counts or persistence policies.
