using System.Buffers.Binary;

namespace UNetLib.LLAPI.Packet;

internal static class TransportFrame
{
    // Unity can combine short Reliable payloads under a single reliable ID.
    // The high bit flags byte-prefixed payloads and is not part of the frame size.
    public const int CombinedFlag = 0x8000;
    public const int MaxLength = CombinedFlag - 1;

    public const int BaseHeaderSize = 3; // Channel ID and frame length.

    public static int HeaderSize(bool reliable, bool sequenced, bool fragmented = false)
    {
        var size = BaseHeaderSize;
        if (reliable)
        {
            size += 2;
        }

        if (sequenced)
        {
            size++;
        }

        if (fragmented)
        {
            size += 3;
        }

        return size;
    }

    public static int Length(ReadOnlySpan<byte> frame)
    {
        return BinaryPrimitives.ReadUInt16BigEndian(frame[1..]) & MaxLength;
    }

    public static bool IsCombined(ReadOnlySpan<byte> frame)
    {
        return (frame[1] & (CombinedFlag >> 8)) != 0;
    }

    public static ReadOnlySpan<byte> ReadCombinedPart(ref ReadOnlySpan<byte> remaining)
    {
        if (remaining.IsEmpty ||
            remaining[0] == 0 ||
            remaining[0] >= remaining.Length)
        {
            throw new InvalidDataException("Invalid combined message length.");
        }

        var part = remaining.Slice(1, remaining[0]);
        remaining = remaining[(1 + part.Length)..];
        return part;
    }
}
