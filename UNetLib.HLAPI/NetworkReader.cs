using System.Drawing;
using System.Numerics;
using System.Text;

namespace UNetLib.HLAPI;

public class NetworkReader
{
    private readonly MemoryStream _stream;
    private readonly BinaryReader _reader;

    public long Position
    {
        get => _stream.Position;
        set => _stream.Position = value;
    }

    public long Length => _stream.Length;

    private const int MaxStringLength = 1024 * 32;

    public NetworkReader(byte[] buffer)
    {
        _stream = new MemoryStream(buffer);
        _reader = new BinaryReader(_stream);
    }

    public char ReadChar() => (char)ReadByte();

    public byte ReadByte() => _reader.ReadByte();

    public sbyte ReadSByte() => _reader.ReadSByte();

    public bool ReadBoolean() => _reader.ReadBoolean();

    public byte[] ReadBytes(int count)
    {
        if (Length - Position < count)
        {
            throw new IndexOutOfRangeException($"ReadBytes() out of range: {count} bytes requested, {Length - Position} bytes available");
        }

        return _reader.ReadBytes(count);
    }

    public short ReadInt16() => _reader.ReadInt16();

    public ushort ReadUInt16() => _reader.ReadUInt16();

    public int ReadInt32() => _reader.ReadInt32();

    public uint ReadUInt32() => _reader.ReadUInt32();

    public long ReadInt64() => _reader.ReadInt64();

    public ulong ReadUInt64() => _reader.ReadUInt64();

    public float ReadSingle() => _reader.ReadSingle();

    public double ReadDouble() => _reader.ReadDouble();

    public uint ReadPackedUInt32() => checked((uint)ReadPackedUInt64());

    public ulong ReadPackedUInt64()
    {
        var prefix = ReadByte();

        if (prefix <= 240)
        {
            return prefix;
        }

        if (prefix <= 248)
        {
            return (ulong)(240 + 256 * (prefix - 241) + ReadByte());
        }

        if (prefix == 249)
        {
            return (ulong)(2288 + 256 * ReadByte() + ReadByte());
        }

        // Prefixes 250 through 255 carry 3 through 8 little-endian bytes.
        var width = prefix - 247;
        ulong value = 0;

        for (var i = 0; i < width; i++)
        {
            value |= (ulong)ReadByte() << (8 * i);
        }

        return value;
    }

    public string ReadString()
    {
        var length = ReadUInt16();

        if (length >= MaxStringLength)
        {
            throw new IndexOutOfRangeException($"ReadString() too long: {length}");
        }

        var bytes = ReadBytes(length);

        return Encoding.UTF8.GetString(bytes);
    }

    public Vector2 ReadVector2() => new(ReadSingle(), ReadSingle());

    public Vector3 ReadVector3() => new(ReadSingle(), ReadSingle(), ReadSingle());

    public Vector4 ReadVector4() => new(ReadSingle(), ReadSingle(), ReadSingle(), ReadSingle());

    public Color ReadColor()
    {
        // Unity 5.5 converts Color to Color32 by clamping, then truncating.
        static int ToByte(float value) => value > 0 ? (int)(MathF.Min(value, 1f) * 255f) : 0;

        var r = ToByte(ReadSingle());
        var g = ToByte(ReadSingle());
        var b = ToByte(ReadSingle());
        var a = ToByte(ReadSingle());

        return Color.FromArgb(a, r, g, b);
    }

    public Color ReadColor32()
    {
        var r = ReadByte();
        var g = ReadByte();
        var b = ReadByte();
        var a = ReadByte();

        return Color.FromArgb(a, r, g, b);
    }

    public Quaternion ReadQuaternion() => new(ReadSingle(), ReadSingle(), ReadSingle(), ReadSingle());

    public Matrix4x4 ReadMatrix4x4() => new(
        ReadSingle(), ReadSingle(), ReadSingle(), ReadSingle(),
        ReadSingle(), ReadSingle(), ReadSingle(), ReadSingle(),
        ReadSingle(), ReadSingle(), ReadSingle(), ReadSingle(),
        ReadSingle(), ReadSingle(), ReadSingle(), ReadSingle());

    public byte[]? ReadBytesAndSize()
    {
        var length = ReadUInt16();

        if (length == 0)
        {
            return null;
        }

        return ReadBytes(length);
    }

    public NetworkInstanceId ReadNetworkId() => new NetworkInstanceId(ReadPackedUInt32());

    public NetworkSceneId ReadSceneId() => new NetworkSceneId(ReadPackedUInt32());

    public NetworkHash128 ReadNetworkHash128()
    {
        return new NetworkHash128
        {
            I0 = ReadByte(),
            I1 = ReadByte(),
            I2 = ReadByte(),
            I3 = ReadByte(),

            I4 = ReadByte(),
            I5 = ReadByte(),
            I6 = ReadByte(),
            I7 = ReadByte(),

            I8 = ReadByte(),
            I9 = ReadByte(),
            I10 = ReadByte(),
            I11 = ReadByte(),

            I12 = ReadByte(),
            I13 = ReadByte(),
            I14 = ReadByte(),
            I15 = ReadByte()
        };
    }
}
