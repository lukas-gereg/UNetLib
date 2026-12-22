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
    private readonly HashSet<byte> _ambiguousGroups = [];
    private List<long>? _outOfOrderStarts;
    private long _discardedBefore;

    // The connection FIFO keeps this frame at its head until all fragments are sent.
    private int _nextIndex;

    internal int PendingGroupCount
    {
        get { return _pendingMessages.Count; }
    }

    internal int PendingStartCount
    {
        get { return _outOfOrderStarts?.Count ?? 0; }
    }

    internal bool HasPartialSend
    {
        get { return _nextIndex != 0; }
    }

    public ReliableFragmentedChannel(UNetClient client, byte channelId)
        : base(client, channelId, reliable: true, fragmented: true)
    {
    }

    public override bool PrepareReceive(ReadOnlySpan<byte> frame, long ordinal)
    {
        if (frame[IndexOffset] == 0)
        {
            if (ordinal <= Client.PacketAcks.ContiguousId)
            {
                // This channel starts one message at a time. Nothing before
                // this confirmed start can still belong to a future suffix.
                // A later group waiting on a gap must not pin that prefix.
                DiscardBefore(ordinal);
            }
            else
            {
                TrackStart(ordinal);
            }
        }

        if (frame[CountOffset] == 1)
        {
            return false;
        }

        if (_outOfOrderStarts is not { Count: > 0 } starts ||
            ordinal >= starts[^1])
        {
            return true;
        }

        var next = starts[NextStartIndex(starts, ordinal)];
        var pending = _pendingMessages.GetValueOrDefault(frame[GroupOffset]);

        return FragmentedMessage.CanFinishBefore(Client.PacketAcks, pending, ordinal, next,
            frame[IndexOffset], frame[CountOffset]);
    }

    protected override void ReceiveReliable(ReadOnlySpan<byte> frame, long ordinal, bool buffered)
    {
        if (!buffered)
        {
            DiscardAbandonedGroups();

            // An abandoned fragment still needs its ACK, but has no payload to deliver.
            if (frame[CountOffset] == 1)
            {
                ReadPayload(frame[HeaderSize..].ToArray());
            }

            return;
        }

        var fragmentedMessageId = frame[GroupOffset];

        if (!_pendingMessages.TryGetValue(fragmentedMessageId, out var pending))
        {
            pending = new FragmentedMessage(Client);
            _pendingMessages.Add(fragmentedMessageId, pending);
        }

        pending.Add(ordinal, frame[IndexOffset], frame[CountOffset], frame[HeaderSize..].ToArray());
        FlushGroup(fragmentedMessageId);
        DiscardAbandonedGroups();
    }

    private void TrackStart(long ordinal)
    {
        var starts = _outOfOrderStarts ??= new();
        var index = starts.BinarySearch(ordinal);

        if (index >= 0)
        {
            return;
        }

        starts.Insert(~index, ordinal);
        ReclaimBefore(starts, ~index);
    }

    private void ReclaimBefore(List<long> starts, int next, ReadOnlySpan<byte> incoming = default)
    {
        var from = _discardedBefore;
        if (next > 0)
        {
            from = starts[next - 1];
        }

        // Until the incoming piece is stored, protect its group and any group
        // that could now assemble, even if this was the last gap in the range.
        var resolved = incoming.IsEmpty && !Client.PacketAcks.HasMissingBetween(from, starts[next]);

        byte? keepGroup = null;
        if (!incoming.IsEmpty && incoming[0] == ChannelId)
        {
            keepGroup = incoming[GroupOffset];
        }

        DiscardRange(from, starts[next], !resolved, keepGroup);

        // Once two starts are in the same contiguous run only the later one matters.
        if (resolved && next > 0)
        {
            starts.RemoveAt(next - 1);
        }
    }

    private static int NextStartIndex(List<long> starts, long ordinal)
    {
        var index = starts.BinarySearch(ordinal);
        if (index >= 0)
        {
            return index + 1;
        }

        return ~index;
    }

    public override void FlushPending()
    {
        // A gap fill on any channel may complete a group or supply its first
        // fragment. Finish assembly before retiring it at the next known start.
        if (_ambiguousGroups.Count > 0)
        {
            foreach (var group in _ambiguousGroups.ToArray())
            {
                FlushGroup(group);
            }
        }

        DiscardAbandonedGroups(afterFlush: true);
        ReclaimForGap();
    }

    internal void ReclaimForGap(ReadOnlySpan<byte> incoming = default)
    {
        var filled = Client.PacketAcks.LastFilledOrdinal;

        if (_outOfOrderStarts is { Count: > 0 } starts && filled < starts[^1])
        {
            ReclaimBefore(starts, NextStartIndex(starts, filled), incoming);
        }
    }

    private void DiscardAbandonedGroups(bool afterFlush = false)
    {
        // The sender finishes or abandons a frame before starting another on
        // this channel. Resolve gaps and deliver newly complete groups first.
        if (!afterFlush && _ambiguousGroups.Count != 0)
        {
            return;
        }

        // Later gaps must not block cleanup behind the contiguous frontier.
        if (_outOfOrderStarts is { Count: > 0 } starts &&
            starts[0] <= Client.PacketAcks.ContiguousId)
        {
            var count = 1;

            while (count < starts.Count &&
                   starts[count] <= Client.PacketAcks.ContiguousId)
            {
                count++;
            }

            DiscardBefore(starts[count - 1]);
            starts.RemoveRange(0, count);
        }
    }

    private void DiscardBefore(long start)
    {
        if (start <= _discardedBefore)
        {
            return;
        }

        DiscardRange(_discardedBefore, start);
        _discardedBefore = start;
    }

    private void DiscardRange(long from, long until, bool checkSuffix = false, byte? keepGroup = null)
    {
        foreach (var (group, pending) in _pendingMessages)
        {
            if (group == keepGroup)
            {
                continue;
            }

            pending.DiscardRange(from, until, checkSuffix);

            if (pending.IsEmpty)
            {
                _pendingMessages.Remove(group);
                _ambiguousGroups.Remove(group);
            }
        }
    }

    private void FlushGroup(byte group)
    {
        while (Client.State != UNetClient.ConnectionState.Disconnected &&
               _pendingMessages.TryGetValue(group, out var pending))
        {
            var payload = pending.TryAssemble(Client.PacketAcks, out var ambiguous);

            if (ambiguous)
            {
                _ambiguousGroups.Add(group);
            }
            else
            {
                _ambiguousGroups.Remove(group);
            }

            if (payload == null)
            {
                return;
            }

            if (pending.IsEmpty)
            {
                _pendingMessages.Remove(group);
            }

            ReadPayload(payload);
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
