namespace UNetLib.Channel;

internal sealed class ReliableSequencedChannel : BaseChannel
{
    private readonly PriorityQueue<(byte Sequence, byte[] Payload), long> _pendingMessages = new();
    private long _lastDelivered;

    private byte _incomingSequenceNumber = 1;

    public ReliableSequencedChannel(UNetClient client, byte channelId)
        : base(client, channelId, reliable: true, sequenced: true) { }

    // A missing predecessor must be deliverable even when the queue is full.
    public override bool PrepareReceive(ReadOnlySpan<byte> frame, long ordinal)
    {
        return (_pendingMessages.TryPeek(out _, out var first) && first < ordinal) ||
            !CanDeliver(frame[5], ordinal);
    }

    protected override void ReceiveReliable(ReadOnlySpan<byte> frame, long ordinal, bool buffered)
    {
        var orderedMessageId = frame[5];
        var payload = frame[HeaderSize..].ToArray();

        if (buffered)
        {
            _pendingMessages.Enqueue((orderedMessageId, payload), ordinal);
        }
        else
        {
            Deliver(ordinal, payload);
        }

        FlushPending();
    }

    private bool CanDeliver(byte sequence, long ordinal)
    {
        // Only unknown IDs could hide a full cycle of this channel.
        return sequence == _incomingSequenceNumber &&
               !Client.PacketAcks.CouldHideSequenceCycle(_lastDelivered, ordinal);
    }

    public override void FlushPending()
    {
        while (Client.State != UNetClient.ConnectionState.Disconnected &&
               _pendingMessages.TryPeek(out var next, out var ordinal) &&
               CanDeliver(next.Sequence, ordinal))
        {
            _pendingMessages.Dequeue();
            Client.ReleaseBuffered(next.Payload.Length);
            Deliver(ordinal, next.Payload);
        }
    }

    private void Deliver(long ordinal, byte[] payload)
    {
        _lastDelivered = ordinal;
        _incomingSequenceNumber++;

        ReadPayload(payload);
    }
}
