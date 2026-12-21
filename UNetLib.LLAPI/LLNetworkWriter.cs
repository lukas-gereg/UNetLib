using System.Net;

namespace UNetLib.LLAPI;

public class LLNetworkWriter
{
    private readonly MemoryStream _stream;
    private readonly BinaryWriter _writer;

    public LLNetworkWriter()
    {
        _stream = new MemoryStream();
        _writer = new BinaryWriter(_stream);
    }

    internal ReadOnlySpan<byte> WrittenSpan => _stream.GetBuffer().AsSpan(0, (int)_stream.Length);

    internal void Reset()
    {
        _stream.SetLength(0);

        // Keep ordinary packet buffers, but release unusually large allocations.
        if (_stream.Capacity > 64 * 1024)
        {
            _stream.Capacity = 0;
        }
    }

    internal void Write(ReadOnlySpan<byte> value) => _writer.Write(value);

    public byte[] ToArray() => _stream.ToArray();

    public void Write(byte value) => _writer.Write(value);

    public void Write(byte[] value) => _writer.Write(value);

    public void Write<T>(T value) where T : Enum
    {
        _writer.Write(Convert.ToByte(value));
    }

    public void Write(ushort value) => _writer.Write((ushort)IPAddress.HostToNetworkOrder((short)value));

    public void Write(uint value) => _writer.Write((uint)IPAddress.HostToNetworkOrder((int)value));
}
