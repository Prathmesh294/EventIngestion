using System.Text.Json;
using System.Text.Json.Serialization;
using EventIngestion.Core;

namespace EventIngestion.Api.Serialization;

internal sealed class ReadingConverter : JsonConverter<DeviceReading>
{
    public override DeviceReading Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            SkipValue(ref reader);
            return default;
        }

        string? deviceId = null;
        DateTimeOffset? timestamp = null;
        double? value = null;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            var property = reader.ValueTextEquals("deviceId"u8) ? 1 :
                reader.ValueTextEquals("timestamp"u8) ? 2 :
                reader.ValueTextEquals("value"u8) ? 3 : 0;
            reader.Read();

            switch (property)
            {
                case 1:
                    deviceId = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
                    break;
                case 2:
                    timestamp = reader.TokenType == JsonTokenType.String &&
                        reader.TryGetDateTime(out var date) && date.Kind != DateTimeKind.Unspecified &&
                        reader.TryGetDateTimeOffset(out var offset) ? offset : null;
                    break;
                case 3:
                    value = reader.TokenType == JsonTokenType.Number && reader.TryGetDouble(out var number)
                        ? number : null;
                    break;
            }

            SkipValue(ref reader);
        }

        return new(deviceId, timestamp, value);
    }

    private static void SkipValue(ref Utf8JsonReader reader)
    {
        if (!reader.TrySkip())
            throw new JsonException("Incomplete reading.");
    }

    public override void Write(Utf8JsonWriter writer, DeviceReading value, JsonSerializerOptions options) =>
        throw new NotSupportedException("This converter is used for inbound readings.");
}
