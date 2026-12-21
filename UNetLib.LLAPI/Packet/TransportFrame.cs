using System.Buffers.Binary;

namespace UNetLib.LLAPI.Packet;

internal static class TransportFrame
{
    // Unity can combine short Reliable payloads under a single reliable ID.
    // The high bit flags byte-prefixed payloads and is not part of the frame size.
    public const int CombinedFlag = 0x8000;
    public const int MaxLength = CombinedFlag - 1;

    public static int Length(ReadOnlySpan<byte> frame) =>
        BinaryPrimitives.ReadUInt16BigEndian(frame[1..]) & MaxLength;

    public static bool IsCombined(ReadOnlySpan<byte> frame) => (frame[1] & (CombinedFlag >> 8)) != 0;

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
