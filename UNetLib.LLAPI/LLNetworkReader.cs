using System.Net;

namespace UNetLib.LLAPI;

public class LLNetworkReader
{
    private readonly MemoryStream _stream;
    private readonly BinaryReader _reader;

    public long Position
    {
        get => _stream.Position;
        set => _stream.Position = value;
    }

    public long Length => _stream.Length;

    public bool IsAtEnd => _stream.Position >= _stream.Length;

    public LLNetworkReader(byte[] buffer)
    {
        _stream = new MemoryStream(buffer);
        _reader = new BinaryReader(_stream);
    }

    public byte ReadByte() => _reader.ReadByte();

    public byte[] ReadBytes(int count) => _reader.ReadBytes(count);

    public T ReadEnum<T>() where T : Enum
    {
        // The wire field is always one byte. Keep the direct cast for byte-backed control packets.
        var value = ReadByte();
        return Enum.GetUnderlyingType(typeof(T)) == typeof(byte)
            ? (T)(object)value
            : (T)Enum.ToObject(typeof(T), value);
    }

    public ushort ReadUInt16() => (ushort)IPAddress.NetworkToHostOrder(_reader.ReadInt16());

    public uint ReadUInt32() => (uint)IPAddress.NetworkToHostOrder(_reader.ReadInt32());
}
