using System.Net.Sockets;

namespace UNetLib.Channel;

internal sealed class ReliableFragmentedChannel : BaseChannel
{
    // The three fragment fields follow the common five-byte reliable header.
    private const int GroupOffset = 5;
    private const int IndexOffset = 6;
    private const int CountOffset = 7;

    private byte _nextFragmentedMessageId = 1;

    private readonly Dictionary<byte, FragmentedMessage> _pendingMessages = new();
    // The connection FIFO keeps this frame at its head until all fragments are sent.
    private int _nextIndex;

    internal bool HasPartialSend
    {
        get { return _nextIndex != 0; }
    }

    public ReliableFragmentedChannel(UNetClient client, byte channelId)
        : base(client, channelId, reliable: true, fragmented: true)
    {
    }

    protected override void ReceiveReliable(ReadOnlySpan<byte> frame, long ordinal, bool buffered)
    {
        var group = frame[GroupOffset];
        if (!_pendingMessages.TryGetValue(group, out var pending))
        {
            pending = new FragmentedMessage(frame[CountOffset]);
            _pendingMessages.Add(group, pending);
        }

        if (pending.AddFragment(frame[IndexOffset], frame[HeaderSize..].ToArray()))
        {
            _pendingMessages.Remove(group);
            ReadPayload(pending.Reassemble());
        }
    }

    protected override void ValidateHeader(ReadOnlySpan<byte> frame)
    {
        if (frame[IndexOffset] >= frame[CountOffset])
        {
            throw new InvalidDataException("Invalid fragment index.");
        }
    }

    protected override ushort GetFragmentSize(int length)
    {
        var size = Client.Config.FragmentSize;

        if (size == 0)
        {
            throw new InvalidOperationException("FragmentSize must be positive.");
        }

        // Unity 5.5 can crash while reassembling large groups. Limit sends to
        // the largest count verified with the player, independent of group ID.
        const int maxFragments = 128;

        if (length > maxFragments * size)
        {
            throw new SocketException((int)SocketError.MessageSize);
        }

        return size;
    }

    public override bool TrySend(ReadOnlySpan<byte> data, ushort fragmentSize)
    {
        var fragmentCount = checked((byte)Math.Max(1, (data.Length + fragmentSize - 1) / fragmentSize));

        while (_nextIndex < fragmentCount)
        {
            if (!Client.HasReliableWindow)
            {
                return false;
            }

            var offset = _nextIndex * fragmentSize;
            var size = Math.Min(fragmentSize, data.Length - offset);

            using var packet = BeginFrame(size);
            packet.Frame[GroupOffset] = _nextFragmentedMessageId;
            packet.Frame[IndexOffset] = (byte)_nextIndex;
            packet.Frame[CountOffset] = fragmentCount;
            data.Slice(offset, size).CopyTo(packet.Frame[HeaderSize..]);

            if (!Client.SendReliablePacket(packet))
            {
                return false;
            }

            _nextIndex++;
        }

        _nextIndex = 0;

        // Unity cycles fragment groups through 1..255 and never acknowledges group zero.
        if (_nextFragmentedMessageId == byte.MaxValue)
        {
            _nextFragmentedMessageId = 1;
        }
        else
        {
            _nextFragmentedMessageId++;
        }

        return true;
    }
}
