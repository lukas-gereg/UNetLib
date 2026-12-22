using System.Buffers.Binary;
using System.Net.Sockets;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Channel;

// A replay has the same wire ordinal but a different local arrival.
internal readonly record struct IncomingPacket(long Ordinal, long Arrival, bool MoreFrames = false);

// All frames start with a channel byte and a big-endian size. Reliable
// frames add a shared message ID. Sequenced frames add a channel counter.
internal class BaseChannel(
    UNetClient client,
    byte channelId,
    bool reliable,
    bool sequenced = false,
    bool canCombine = false,
    bool fragmented = false)
{
    protected readonly UNetClient Client = client;
    protected readonly byte ChannelId = channelId;
    private byte _nextSequence = 1;

    public bool IsReliable { get; } = reliable;
    public bool CanCombine { get; } = canCombine;
    public int HeaderSize { get; } = TransportFrame.HeaderSize(reliable, sequenced, fragmented);

    // The caller validates every frame before applying any ACK or invoking a callback.
    public int ValidateFrame(ReadOnlySpan<byte> frames)
    {
        if (frames.Length < HeaderSize)
        {
            throw new InvalidDataException("Truncated message header.");
        }

        var length = TransportFrame.Length(frames);

        if (length < HeaderSize || length > frames.Length)
        {
            throw new InvalidDataException("Invalid message length.");
        }

        if (TransportFrame.IsCombined(frames))
        {
            if (!CanCombine)
            {
                throw new InvalidDataException("Unexpected combined message.");
            }

            var payload = frames[HeaderSize..length];

            do
            {
                TransportFrame.ReadCombinedPart(ref payload);
            } while (!payload.IsEmpty);
        }

        ValidateHeader(frames[..length]);
        return length;
    }

    protected virtual void ValidateHeader(ReadOnlySpan<byte> frame) { }

    // Keep the validated fragment size with the queued frame even if the config changes.
    public ushort ValidateSend(int length, int frameLimit)
    {
        var fragmentSize = GetFragmentSize(length);
        var payloadSize = length;
        if (fragmentSize != 0)
        {
            payloadSize = Math.Min(length, fragmentSize);
        }

        if (payloadSize > frameLimit - HeaderSize)
        {
            throw new SocketException((int)SocketError.MessageSize);
        }

        return fragmentSize;
    }

    protected virtual ushort GetFragmentSize(int length)
    {
        return 0;
    }

    // The entire datagram has already been checked before any ACK or callback.
    public virtual void Process(ReadOnlySpan<byte> frame, IncomingPacket packet)
    {
        if (!IsReliable)
        {
            ReadPayload(frame[HeaderSize..].ToArray());
            return;
        }

        if (Client.ReceiveReliableMessage(this, frame, packet, out var ordinal, out var buffered))
        {
            ReceiveReliable(frame, ordinal, buffered);
        }
    }

    // Called under SendLock before acknowledging. Reclaim obsolete data and
    // return whether the new payload needs a receive budget reservation.
    public virtual bool PrepareReceive(ReadOnlySpan<byte> frame, long ordinal)
    {
        return false;
    }

    protected virtual void ReceiveReliable(ReadOnlySpan<byte> frame, long ordinal, bool buffered)
    {
        var payload = frame[HeaderSize..];

        if (!TransportFrame.IsCombined(frame))
        {
            ReadPayload(payload.ToArray());
            return;
        }

        // Retries duplicate the whole frame. Deduplicate once, then deliver each part.
        while (!payload.IsEmpty &&
               Client.State != UNetClient.ConnectionState.Disconnected)
        {
            ReadPayload(TransportFrame.ReadCombinedPart(ref payload).ToArray());
        }
    }

    public virtual void FlushPending() { }

    protected PacketLease BeginFrame(int payloadSize)
    {
        var packet = Client.BeginPacket(HeaderSize + payloadSize);
        var frame = packet.Frame;

        frame[0] = ChannelId;
        BinaryPrimitives.WriteUInt16BigEndian(frame[1..], (ushort)frame.Length);
        if (IsReliable)
        {
            BinaryPrimitives.WriteUInt16BigEndian(frame[TransportFrame.BaseHeaderSize..], Client.NextMessageId);
        }

        return packet;
    }

    public virtual bool TrySend(ReadOnlySpan<byte> data, ushort fragmentSize)
    {
        // A raw empty send has always emitted only the transport header.
        if (data.IsEmpty)
        {
            using var empty = Client.BeginPacket(0);
            Client.SendPacket(empty);
            return true;
        }

        using var packet = BeginFrame(data.Length);
        if (sequenced)
        {
            packet.Frame[HeaderSize - 1] = _nextSequence;
        }

        data.CopyTo(packet.Frame[HeaderSize..]);
        if (IsReliable)
        {
            if (!Client.SendReliablePacket(packet))
            {
                return false;
            }
        }
        else
        {
            Client.SendPacket(packet);
        }

        if (sequenced)
        {
            _nextSequence++;
        }

        return true;
    }

    protected void ReadPayload(byte[] payload)
    {
        // The transport may already have acknowledged later buffered messages.
        // Report callback errors per delivery so those messages can still drain.
        try
        {
            Client.EventListener.OnNetworkReceive(Client, new ArraySegment<byte>(payload), ChannelId);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Receive callback failed for {Client.RemoteEndPoint} on channel {ChannelId}: {ex}");
        }
    }
}
