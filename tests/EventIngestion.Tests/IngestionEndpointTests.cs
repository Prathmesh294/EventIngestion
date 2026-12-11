using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using EventIngestion.Api.Services;
using EventIngestion.Core;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;

namespace EventIngestion.Tests;

public sealed class IngestionEndpointTests : IClassFixture<IngestionEndpointTests.ApiFactory>
{
    private readonly ApiFactory factory;
    private readonly HttpClient client;

    public IngestionEndpointTests(ApiFactory factory)
    {
        this.factory = factory;
        client = factory.CreateClient();
    }

    [Fact]
    public async Task AcceptsMultipleDevicesThenReturnsAggregate()
    {
        using var post = await Send("[{\"deviceId\":\"primary\",\"timestamp\":\"2025-12-31T23:59:50Z\",\"value\":9}," +
            "{\"deviceId\":\"primary\",\"timestamp\":\"2026-01-01T05:29:30+05:30\",\"value\":3}," +
            JsonReading("secondary") + "]");
        Assert.Equal(new IngestionResult(3, 3), await ReadCounts(post));

        var aggregate = await client.GetFromJsonAsync<DeviceAggregate>("/api/devices/primary/aggregates");
        Assert.Equal(new DeviceAggregate("primary", 2, 3, 9, 6), aggregate);
    }

    [Theory]
    [InlineData(50_000, HttpStatusCode.OK)]
    [InlineData(50_001, HttpStatusCode.BadRequest)]
    public async Task EnforcesBatchLimitAcrossAllElements(int length, HttpStatusCode expected)
    {
        var id = $"boundary-{length}";
        using var response = await Send("[" + string.Join(",", Enumerable.Repeat(JsonReading(id), length)) + "]");
        Assert.Equal(expected, response.StatusCode);
        Assert.Equal(new IngestionResult(length, 50_000), await ReadCounts(response));
        var aggregate = await client.GetFromJsonAsync<DeviceAggregate>($"/api/devices/{id}/aggregates");
        Assert.Equal(50_000, aggregate!.Count);
    }

    [Fact]
    public async Task CountsSemanticFailuresAndContinues()
    {
        var body = "[" + string.Join(",", new[]
        {
            "null", "7", "[]", "{}", "{\"deviceId\":\" \",\"timestamp\":\"2026-01-01T00:00:00Z\",\"value\":3}",
            "{\"deviceId\":\"invalid\",\"timestamp\":\"bad\",\"value\":1}",
            "{\"deviceId\":\"invalid\",\"timestamp\":\"2026-01-01T00:00:00\",\"value\":1}",
            "{\"deviceId\":\"invalid\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"value\":1e999}",
            "{\"deviceId\":\"invalid\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"value\":{\"unexpected\":[1]}}",
            JsonReading("valid-after-invalid")
        }) + "]";
        using var response = await Send(body);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(new IngestionResult(10, 1), await ReadCounts(response));
        var aggregate = await client.GetFromJsonAsync<DeviceAggregate>("/api/devices/valid-after-invalid/aggregates");
        Assert.Equal(1, aggregate!.Count);
    }

    [Theory]
    [InlineData("null")]
    [InlineData("{}")]
    [InlineData("123")]
    [InlineData(" ")]
    [InlineData("[}")]
    [InlineData("[] {}")]
    public async Task InvalidDocumentReturnsProblemDetails(string body)
    {
        using var response = await Send(body);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType!.MediaType);
        Assert.Equal(new IngestionResult(0, 0), await ReadCounts(response));
    }

    [Fact]
    public async Task EmptyBatchAndUnknownDeviceHaveDocumentedResponses()
    {
        using var post = await Send("[]");
        Assert.Equal(HttpStatusCode.OK, post.StatusCode);
        Assert.Equal(new IngestionResult(0, 0), await ReadCounts(post));
        using var get = await client.GetAsync("/api/devices/unknown/aggregates");
        Assert.Equal(HttpStatusCode.NotFound, get.StatusCode);
    }

    [Fact]
    public async Task ChecksMediaTypeAndDeclaredBodySize()
    {
        using var invalidType = await client.PostAsync("/api/readings", new StringContent("[]"));
        Assert.Equal(HttpStatusCode.UnsupportedMediaType, invalidType.StatusCode);
        using var largeBody = new StringContent("[]", Encoding.UTF8, "application/json");
        largeBody.Headers.ContentLength = IngestionOptions.BodyLimitBytes + 1;
        using var oversized = await client.PostAsync("/api/readings", largeBody);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, oversized.StatusCode);
    }

    [Fact]
    public async Task AcceptsConcurrentHttpRequests()
    {
        var posts = Enumerable.Range(0, 12).Select(_ => Send("[" + JsonReading("concurrent") + "]"));
        foreach (var response in await Task.WhenAll(posts))
        {
            using (response)
                Assert.Equal(new IngestionResult(1, 1), await ReadCounts(response));
        }

        var result = await client.GetFromJsonAsync<DeviceAggregate>("/api/devices/concurrent/aggregates");
        Assert.Equal(12, result!.Count);
    }

    [Fact]
    public async Task OpenApiDocumentsBothRoutesAndStreamingBody()
    {
        var raw = await client.GetStringAsync("/openapi/v1.json");
        using var document = JsonDocument.Parse(raw);
        var paths = document.RootElement.GetProperty("paths");
        var body = paths.GetProperty("/api/readings").GetProperty("post").GetProperty("requestBody");
        Assert.Equal("array", body.GetProperty("content").GetProperty("application/json").GetProperty("schema")
            .GetProperty("type").GetString());
        Assert.True(paths.GetProperty("/api/devices/{deviceId}/aggregates").TryGetProperty("get", out _));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CommitsBeforeReadingNextChunkAndRetainsPrefixOnFailure(bool cancel)
    {
        var options = new IngestionOptions();
        var engine = new AggregationService(new TestClock(), options);
        var service = new ReadingIngestionService(engine, options, NullLogger<ReadingIngestionService>.Instance);
        using var cancellation = new CancellationTokenSource();
        using var stream = new ChunkedStream("[" + JsonReading("prefix") + ", ", () =>
        {
            Assert.Equal(1, engine.Query("prefix")?.Count);
            if (cancel)
                cancellation.Cancel();
        });

        if (cancel)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => service.ProcessAsync(stream, cancellation.Token));
        else
        {
            var outcome = await service.ProcessAsync(stream, cancellation.Token);
            Assert.Equal(400, outcome.StatusCode);
            Assert.Equal(new IngestionResult(1, 1), outcome.Counts);
        }

        Assert.Equal(1, engine.Query("prefix")?.Count);
    }

    [Fact]
    public async Task EncodedSlashAndLiteralPercentEscapeRemainDistinct()
    {
        using var response = await Send("[" + JsonReading("part/one") + "," +
            JsonReading("part%2Fone").Replace("\"value\":2", "\"value\":3") + "]");
        Assert.Equal(new IngestionResult(2, 2), await ReadCounts(response));
        var slash = await GetWithRawTarget("part%2Fone");
        var escape = await GetWithRawTarget("part%252Fone");
        Assert.Equal(new DeviceAggregate("part/one", 1, 2, 2, 2), slash);
        Assert.Equal(new DeviceAggregate("part%2Fone", 1, 3, 3, 3), escape);
    }

    private async Task<DeviceAggregate?> GetWithRawTarget(string rawId)
    {
        const string routingPath = "/api/devices/part%2Fone/aggregates";
        var response = await factory.Server.SendAsync(context =>
        {
            context.Request.Method = "GET";
            context.Request.Path = routingPath;
            context.Features.Get<Microsoft.AspNetCore.Http.Features.IHttpRequestFeature>()!.RawTarget =
                $"/api/devices/{rawId}/aggregates";
        });
        return await JsonSerializer.DeserializeAsync<DeviceAggregate>(
            response.Response.Body, new JsonSerializerOptions(JsonSerializerDefaults.Web));
    }

    private Task<HttpResponseMessage> Send(string body) =>
        client.PostAsync("/api/readings", new StringContent(body, Encoding.UTF8, "application/json"));

    private static async Task<IngestionResult> ReadCounts(HttpResponseMessage response) =>
        await response.Content.ReadFromJsonAsync<IngestionResult>();

    private static string JsonReading(string id) =>
        $$"""{"deviceId":"{{id}}","timestamp":"2026-01-01T00:00:00Z","value":2}""";

    public sealed class ApiFactory : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder) =>
            builder.ConfigureServices(services =>
            {
                services.RemoveAll<TimeProvider>();
                services.AddSingleton<TimeProvider, TestClock>();
            });
    }

    private sealed class ChunkedStream(string firstChunk, Action beforeSecondChunk) : MemoryStream
    {
        private int reads;
        public override bool CanSeek => false;

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            switch (reads++)
            {
                case 0:
                    return ValueTask.FromResult(Encoding.UTF8.GetBytes(firstChunk.AsSpan(), buffer.Span));
                case 1:
                    beforeSecondChunk();
                    cancellationToken.ThrowIfCancellationRequested();
                    buffer.Span[0] = (byte)'}';
                    return ValueTask.FromResult(1);
                default:
                    return ValueTask.FromResult(0);
            }
        }
    }
}
