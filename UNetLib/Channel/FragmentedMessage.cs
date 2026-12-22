namespace UNetLib.Channel;

// Multiple generations of a byte-sized group can be incomplete at the same time.
// Reliable ordinals order fragments even when other channels consume IDs between them.
internal sealed class FragmentedMessage(UNetClient client)
{
    private readonly record struct Fragment(byte Index, byte Count, byte[] Data);

    private readonly SortedList<long, Fragment> _parts = new();

    public bool IsEmpty
    {
        get { return _parts.Count == 0; }
    }

    // Both newly arrived and retained fragments need enough later pieces or
    // missing reliable IDs before the next message starts on this channel.
    public static bool CanFinishBefore(
        PacketAcks acks,
        FragmentedMessage? pending,
        long ordinal,
        long until,
        byte index,
        byte count)
    {
        var needed = count - index - 1;

        if (needed == 0)
        {
            return true;
        }

        if (pending != null)
        {
            var parts = pending._parts;

            for (var i = parts.Count - 1; i >= 0 && parts.Keys[i] > ordinal; i--)
            {
                var part = parts.Values[i];

                if (parts.Keys[i] >= until ||
                    part.Count != count ||
                    part.Index <= index)
                {
                    continue;
                }

                if (--needed == 0)
                {
                    return true;
                }
            }
        }

        return acks.HasMissingBetween(ordinal, until, needed);
    }

    public void DiscardRange(long from, long until, bool checkSuffix)
    {
        if (IsEmpty || _parts.Keys[0] >= until)
        {
            return;
        }

        for (var i = _parts.Count - 1; i >= 0 && _parts.Keys[i] >= from; i--)
        {
            var ordinal = _parts.Keys[i];

            if (ordinal >= until)
            {
                continue;
            }

            var part = _parts.Values[i];

            if (!checkSuffix ||
                !CanFinishBefore(client.PacketAcks, this, ordinal, until, part.Index, part.Count))
            {
                Remove(i);
            }
        }
    }

    private void Remove(int index)
    {
        client.ReleaseBuffered(_parts.Values[index].Data.Length);
        _parts.RemoveAt(index);
    }

    public void Add(long ordinal, byte index, byte count, byte[] data)
    {
        _parts.Add(ordinal, new Fragment(index, count, data));
    }

    public byte[]? TryAssemble(PacketAcks acks, out bool ambiguous)
    {
        ambiguous = false;

        for (var start = 0; start < _parts.Count; start++)
        {
            var first = _parts.Values[start];

            if (first.Index != 0 || first.Count > _parts.Count - start)
            {
                continue;
            }

            if (TryMeasure(start, first, acks, out var size, out var hasGap))
            {
                return TakePayload(start, first.Count, size);
            }

            // Another generation may still assemble, but remember to revisit this one.
            ambiguous |= hasGap;
        }

        return null;
    }

    private bool TryMeasure(int start, Fragment first, PacketAcks acks, out int size, out bool hasGap)
    {
        size = first.Data.Length;
        hasGap = false;

        for (var index = 1; index < first.Count; index++)
        {
            var position = start + index;
            var part = _parts.Values[position];

            if (part.Index != index || part.Count != first.Count)
            {
                return false;
            }

            // Even a small gap can hide the start of a newer generation.
            if (acks.HasMissingBetween(_parts.Keys[position - 1], _parts.Keys[position]))
            {
                hasGap = true;
                return false;
            }

            size += part.Data.Length;
        }

        return true;
    }

    private byte[] TakePayload(int start, int count, int size)
    {
        var payload = new byte[size];
        var offset = 0;

        for (var i = 0; i < count; i++)
        {
            var bytes = _parts.Values[start + i].Data;
            bytes.CopyTo(payload, offset);
            offset += bytes.Length;
        }

        for (var i = count - 1; i >= 0; i--)
        {
            Remove(start + i);
        }

        return payload;
    }
}
