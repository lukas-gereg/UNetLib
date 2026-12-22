using System.Buffers;

namespace UNetLib;

// A nested send rents its own buffer. Only the initialized part goes on the wire.
internal readonly ref struct PacketLease
{
    private readonly byte[] _buffer;

    public Span<byte> Data { get; }
    public Span<byte> Frame { get; }

    public PacketLease(int headerLength, int frameLength)
    {
        var length = headerLength + frameLength;
        _buffer = ArrayPool<byte>.Shared.Rent(length);
        Data = _buffer.AsSpan(0, length);
        Frame = Data[headerLength..];
    }

    public void Dispose()
    {
        ArrayPool<byte>.Shared.Return(_buffer);
    }
}
