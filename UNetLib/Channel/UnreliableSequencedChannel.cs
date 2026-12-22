namespace UNetLib.Channel;

internal sealed class UnreliableSequencedChannel(UNetClient client, byte channelId)
    : BaseChannel(client, channelId, reliable: false, sequenced: true)
{
    private IncomingPacket? _lastPacket;
    private byte _lastReceived;

    public override void Process(ReadOnlySpan<byte> frame, IncomingPacket packet)
    {
        var orderedMessageId = frame[3];

        if (_lastPacket is { } previous && IsLateOrDuplicate(packet, previous, orderedMessageId))
        {
            return;
        }

        _lastPacket = packet;
        _lastReceived = orderedMessageId;

        ReadPayload(frame[HeaderSize..].ToArray());
    }

    private bool IsLateOrDuplicate(IncomingPacket packet, IncomingPacket previous, byte sequence)
    {
        // Only messages packed together need the short sequence comparison.
        // A late datagram can otherwise look new after just 129 messages.
        if (packet.Arrival == previous.Arrival)
        {
            return unchecked((byte)(sequence - _lastReceived)) is 0 or >= 128;
        }

        return packet.Ordinal <= previous.Ordinal;
    }
}
