using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Channel;

// A connection's channels share a reliable ID space and a receive budget.
// Closing a gap on one channel can unblock a different channel.
internal sealed class ChannelSet
{
    private readonly UNetClient _client;
    private readonly BaseChannel[] _channels;
    private BufferUsage _incoming;

    public bool UsesAcks { get; }

    public BaseChannel this[byte id]
    {
        get { return _channels[id]; }
    }

    public ChannelSet(UNetClient client)
    {
        _client = client;
        var config = client.Config;

        if (config.Channels.Count > byte.MaxValue + 1)
        {
            throw new ArgumentOutOfRangeException(nameof(config.Channels), "Channel IDs must fit in one byte.");
        }

        _channels = new BaseChannel[config.Channels.Count];

        for (var index = 0; index < _channels.Length; index++)
        {
            var id = (byte)index;
            var channel = Create(client, id, config.GetChannelType(id));
            _channels[index] = channel;
            UsesAcks |= channel.IsReliable;
        }

        if (UsesAcks && config.IsAcksLong)
        {
            throw new NotSupportedException("Long ACK masks are not implemented.");
        }
    }

    private static BaseChannel Create(UNetClient client, byte id, QosType qosType)
    {
        return qosType switch
        {
            QosType.Unreliable => new BaseChannel(client, id, reliable: false),
            QosType.UnreliableSequenced => new UnreliableSequencedChannel(client, id),
            QosType.Reliable => new BaseChannel(client, id, reliable: true, canCombine: true),
            QosType.AllCostDelivery => new BaseChannel(client, id, reliable: true),
            QosType.ReliableFragmented => new ReliableFragmentedChannel(client, id),
            QosType.ReliableSequenced => new ReliableSequencedChannel(client, id),
            _ => throw new NotSupportedException($"QosType {qosType} is not supported!")
        };
    }

    // Check the whole datagram before applying its ACK mask or delivering
    // earlier messages. Only visit headers, leaving payloads in the UDP buffer.
    public bool ValidateFrames(ReadOnlySpan<byte> frames)
    {
        while (!frames.IsEmpty)
        {
            var channelId = frames[0];

            if (channelId >= _channels.Length)
            {
                return false;
            }

            var length = _channels[channelId].ValidateFrame(frames);
            frames = frames[length..];
        }

        return true;
    }

    public void Dispatch(ReadOnlySpan<byte> frames, IncomingPacket packet)
    {
        while (!frames.IsEmpty &&
               _client.State != UNetClient.ConnectionState.Disconnected)
        {
            var length = TransportFrame.Length(frames);
            var previous = _client.PacketAcks.LastFilledOrdinal;
            var channel = _channels[frames[0]];

            channel.Process(frames[..length], packet with { MoreFrames = frames.Length > length });
            frames = frames[length..];

            if (previous != _client.PacketAcks.LastFilledOrdinal)
            {
                FlushPending();
            }
        }
    }

    private void FlushPending()
    {
        foreach (var channel in _channels)
        {
            if (_client.State == UNetClient.ConnectionState.Disconnected)
            {
                return;
            }

            channel.FlushPending();
        }
    }

    public bool TryReserveIncoming(BaseChannel channel, ReadOnlySpan<byte> frame, long ordinal)
    {
        var length = frame.Length - channel.HeaderSize;
        var config = _client.Config;

        bool Reserve()
        {
            return _incoming.TryReserve(length,
                config.MaxBufferedReceiveMessages, config.MaxBufferedReceiveBytes);
        }

        if (Reserve())
        {
            return true;
        }

        if (ordinal != _client.PacketAcks.LastFilledOrdinal)
        {
            return false;
        }

        // A gap fill can invalidate fragments on any channel sharing this budget.
        // Reclaim only under pressure. Delivery still happens outside SendLock.
        foreach (var candidate in _channels)
        {
            if (candidate is ReliableFragmentedChannel fragmented)
            {
                fragmented.ReclaimForGap(frame);
            }
        }

        return Reserve();
    }

    public void ReleaseBuffered(int length)
    {
        _incoming.Release(length);
    }
}
