using System.Text.Json;

namespace EventIngestion.Api.Serialization;

// The serializer accepts a null root. Require an array while forwarding every byte unchanged.
internal sealed class JsonArrayStream(Stream source) : Stream
{
    private bool hasArrayRoot;

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var read = await source.ReadAsync(buffer, cancellationToken);
        if (!hasArrayRoot)
            CheckRoot(buffer.Span[..read]);
        return read;
    }

    private void CheckRoot(ReadOnlySpan<byte> bytes)
    {
        foreach (var value in bytes)
        {
            if (value is (byte)' ' or (byte)'\r' or (byte)'\n' or (byte)'\t')
                continue;

            if (value != (byte)'[')
                throw new JsonException("Expected an array root.");

            hasArrayRoot = true;
            return;
        }
    }

    public override bool CanRead => true;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override void Flush() => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
