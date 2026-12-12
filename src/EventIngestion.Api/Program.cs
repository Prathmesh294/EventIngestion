using EventIngestion.Api.Interfaces;
using EventIngestion.Api.Services;
using EventIngestion.Api.Workers;
using EventIngestion.Core;
using Microsoft.OpenApi;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.ConfigureKestrel(server => server.Limits.MaxRequestBodySize = IngestionOptions.BodyLimitBytes);
builder.Services.AddProblemDetails();
builder.Services.AddControllers();
builder.Services.AddOpenApi(options =>
{
    options.AddOperationTransformer(async (operation, context, token) =>
    {
        if (context.Description.ActionDescriptor.RouteValues["controller"] != "Readings")
            return;

        var schema = await context.GetOrCreateSchemaAsync(typeof(DeviceReading[]), cancellationToken: token);
        operation.RequestBody = new OpenApiRequestBody
        {
            Required = true,
            Description = "Stream a top-level array of up to 50,000 readings.",
            Content = new Dictionary<string, OpenApiMediaType>
            {
                ["application/json"] = new() { Schema = schema }
            }
        };
    });
});
builder.Services.AddOptions<IngestionOptions>()
    .BindConfiguration("Ingestion")
    .Validate(o => o.MaxBatchSize is > 0 and <= IngestionOptions.MaximumBatchSize &&
        o.MaxDeviceIdLength is > 0 and <= 128 && o.CleanupIntervalSeconds is > 0 and <= 3600,
        "Check the ingestion batch size, device ID length and cleanup interval.")
    .ValidateOnStart();
builder.Services.AddSingleton(sp => sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<IngestionOptions>>().Value);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<AggregationService>();
builder.Services.AddSingleton<IReadingIngestionService, ReadingIngestionService>();
builder.Services.AddSingleton<IDeviceAggregateService, DeviceAggregateService>();
builder.Services.AddHostedService<ExpirationWorker>();

var app = builder.Build();
app.UseExceptionHandler();
app.UseStatusCodePages();
app.MapControllers();
app.MapOpenApi();
app.UseSwaggerUI(options =>
{
    options.DocumentTitle = "EventIngestion API";
    options.SwaggerEndpoint("../openapi/v1.json", "EventIngestion v1");
});
app.Run();

public partial class Program;
