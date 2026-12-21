using System.Drawing;
using System.Numerics;
using System.Text;

namespace UNetLib.HLAPI;

public class NetworkWriter
{
    private readonly MemoryStream _stream;
    private readonly BinaryWriter _writer;

    private const int MaxStringLength = 1024 * 32;

    public NetworkWriter()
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

    public byte[] ToArray() => _stream.ToArray();

    // Unity 5.5 sends the low byte of a char. Strings use UTF-8 separately.
    public void Write(char value) => Write(unchecked((byte)value));

    public void Write(byte value) => _writer.Write(value);

    public void Write(sbyte value) => _writer.Write(value);

    public void Write(bool value) => _writer.Write(value);

    public void Write(byte[] value) => _writer.Write(value);

    public void Write(short value) => _writer.Write(value);

    public void Write(ushort value) => _writer.Write(value);

    public void Write(int value) => _writer.Write(value);

    public void Write(uint value) => _writer.Write(value);

    public void Write(long value) => _writer.Write(value);

    public void Write(ulong value) => _writer.Write(value);

    public void Write(float value) => _writer.Write(value);

    public void Write(double value) => _writer.Write(value);

    public void WritePackedUInt32(uint value) => WritePackedUInt64(value);

    public void WritePackedUInt64(ulong value)
    {
        if (value <= 240)
        {
            Write((byte)value);
            return;
        }

        if (value <= 2287)
        {
            value -= 240;
            Write((byte)(241 + (value >> 8)));
            Write((byte)value);
        }
        else if (value <= 67823)
        {
            value -= 2288;
            Write((byte)249);
            Write((byte)(value >> 8));
            Write((byte)value);
        }
        else
        {
            // Prefixes 250 through 255 carry 3 through 8 little-endian bytes.
            var width = BitOperations.Log2(value) / 8 + 1;
            Write((byte)(247 + width));

            for (int i = 0; i < width; i++)
            {
                Write((byte)(value >> (8 * i)));
            }
        }
    }

    public void Write(string? value)
    {
        var length = Encoding.UTF8.GetByteCount(value.AsSpan());

        if (length >= MaxStringLength)
        {
            throw new IndexOutOfRangeException($"Write(string) too long: {length}");
        }

        Write((ushort)length);

        if (length == 0)
        {
            return;
        }

        var start = (int)_stream.Position;
        _stream.SetLength(start + length);
        Encoding.UTF8.GetBytes(value.AsSpan(), _stream.GetBuffer().AsSpan(start, length));
        _stream.Position += length;
    }

    public void Write(Vector2 value)
    {
        Write(value.X);
        Write(value.Y);
    }

    public void Write(Vector3 value)
    {
        Write(value.X);
        Write(value.Y);
        Write(value.Z);
    }

    public void Write(Vector4 value)
    {
        Write(value.X);
        Write(value.Y);
        Write(value.Z);
        Write(value.W);
    }

    public void Write(Color value, bool asByte = false)
    {
        if (asByte)
        {
            Write(value.R);
            Write(value.G);
            Write(value.B);
            Write(value.A);
        }
        else
        {
            Write(value.R / 255f);
            Write(value.G / 255f);
            Write(value.B / 255f);
            Write(value.A / 255f);
        }
    }

    public void Write(Quaternion value)
    {
        Write(value.X);
        Write(value.Y);
        Write(value.Z);
        Write(value.W);
    }

    public void Write(Matrix4x4 value)
    {
        Write(value.M11);
        Write(value.M12);
        Write(value.M13);
        Write(value.M14);

        Write(value.M21);
        Write(value.M22);
        Write(value.M23);
        Write(value.M24);

        Write(value.M31);
        Write(value.M32);
        Write(value.M33);
        Write(value.M34);

        Write(value.M41);
        Write(value.M42);
        Write(value.M43);
        Write(value.M44);
    }

    public void WriteBytesAndSize(byte[]? buffer, int count)
    {
        if ((uint)count > ushort.MaxValue || count > (buffer?.Length ?? 0))
        {
            throw new ArgumentOutOfRangeException(nameof(count));
        }

        Write((ushort)count);

        if (count != 0)
        {
            _writer.Write(buffer!, 0, count);
        }
    }

    public void WriteBytesFull(byte[]? buffer) => WriteBytesAndSize(buffer, buffer?.Length ?? 0);

    public void Write(NetworkInstanceId value) => WritePackedUInt32(value.Value);

    public void Write(NetworkSceneId value) => WritePackedUInt32(value.Value);

    public void Write(NetworkHash128 value)
    {
        Write(value.I0);
        Write(value.I1);
        Write(value.I2);
        Write(value.I3);

        Write(value.I4);
        Write(value.I5);
        Write(value.I6);
        Write(value.I7);

        Write(value.I8);
        Write(value.I9);
        Write(value.I10);
        Write(value.I11);

        Write(value.I12);
        Write(value.I13);
        Write(value.I14);
        Write(value.I15);
    }
}
