using System.Collections;

namespace UNetLib;

internal sealed class PacketAcks
{
    internal const int MaskWidth = sizeof(uint) * 8;
    private const int HalfRange = 1 << 15;
    private const int Quarter = HalfRange / 2;

    // Allocate only on the first gap. Even a jump of 65,535 costs at most 8 KiB of bits.
    private BitArray? _missingMessages;

    private long _latest;
    private long _contiguousId;

    // Packet IDs and reliable IDs wrap independently. Keep the packet at each
    // quarter of the reliable ID space for two cycles, including old gaps.
    private long?[]? _packetCheckpoints;

    private ushort LastReceivedMessageId
    {
        get { return (ushort)_latest; }
    }

    public long ContiguousId
    {
        get { return _contiguousId; }
    }

    public long LastFilledOrdinal { get; private set; }

    public bool CouldHideSequenceCycle(long lastDelivered, long ordinal)
    {
        return HasMissingBetween(lastDelivered, ordinal, 256);
    }

    public bool HasMissingBetween(long previous, long ordinal, int required = 1)
    {
        var start = Math.Max(previous, _contiguousId);

        if (_missingMessages == null || ordinal - start <= required)
        {
            return false;
        }

        var missing = 0;

        for (var id = start + 1; id < ordinal; id++)
        {
            if (_missingMessages[(ushort)id] && ++missing == required)
            {
                return true;
            }
        }

        return false;
    }

    public long GetOrdinal(ushort id)
    {
        return _latest - (ushort)(LastReceivedMessageId - id);
    }

    private bool PredatesGeneration(long ordinal, long? packet)
    {
        if (ordinal <= ushort.MaxValue || _packetCheckpoints == null)
        {
            return false;
        }

        // Use the start of the quarter containing the midpoint between uses.
        // This leaves at least 16,384 IDs of separation from the previous use.
        var checkpoint = ordinal / Quarter - 2;
        return packet <= _packetCheckpoints[checkpoint % _packetCheckpoints.Length];
    }

    public bool ReceiveMessage(ushort messageId)
    {
        return ReceiveMessage(messageId, null, out _);
    }

    public bool ReceiveMessage(ushort messageId, long? packet, out bool acknowledge)
    {
        acknowledge = true;
        var distance = (ushort)(messageId - LastReceivedMessageId);

        if (distance == 0)
        {
            return false;
        }

        var wrapped = _latest > ushort.MaxValue;
        var older = distance >= HalfRange && (wrapped || messageId < LastReceivedMessageId);
        var next = _latest + distance;

        // A replay cannot acknowledge the next use of an ID. It may still
        // close a gap from the previous cycle if its packet is recent enough.
        var ambiguous = (wrapped && distance == HalfRange) ||
                        (!older && PredatesGeneration(next, packet));

        if (older || ambiguous)
        {
            return TryFillGap(messageId, packet, ambiguous, out acknowledge);
        }

        RecordAdvance(messageId, distance, next, packet);
        return true;
    }

    private bool TryFillGap(ushort messageId, long? packet, bool ambiguous, out bool acknowledge)
    {
        if (_missingMessages == null || !_missingMessages[messageId])
        {
            acknowledge = !ambiguous;
            return false;
        }

        var ordinal = GetOrdinal(messageId);

        if (PredatesGeneration(ordinal, packet))
        {
            acknowledge = false;
            return false;
        }

        acknowledge = true;
        _missingMessages[messageId] = false;
        LastFilledOrdinal = ordinal;

        AdvanceContiguousId();
        return true;
    }

    private void RecordAdvance(ushort messageId, ushort distance, long next, long? packet)
    {
        if (distance > 1)
        {
            _missingMessages ??= new BitArray(ushort.MaxValue + 1);

            for (var i = 1; i < distance; i++)
            {
                _missingMessages[(ushort)(LastReceivedMessageId + i)] = true;
            }
        }

        // A newly reused ID supersedes any gap from the previous cycle.
        if (_missingMessages != null)
        {
            _missingMessages[messageId] = false;
        }

        if (packet.HasValue && next / Quarter != _latest / Quarter)
        {
            _packetCheckpoints ??= new long?[8];

            for (var block = _latest / Quarter + 1; block <= next / Quarter; block++)
            {
                _packetCheckpoints[block % _packetCheckpoints.Length] = packet;
            }
        }

        _latest = next;
        AdvanceContiguousId();
    }

    private void AdvanceContiguousId()
    {
        while (_contiguousId < _latest &&
               _missingMessages?[(ushort)(_contiguousId + 1)] != true)
        {
            _contiguousId++;
        }
    }

    public (ushort lastReceivedMessageId, uint mask) GetAcks((long First, long Last)? range = null)
    {
        // Prefer the latest mask unless it would exclude an older retry.
        // Moving this ACK's anchor never rewinds the receive state.
        var anchor = LastReceivedMessageId;
        if (range is { } ids && _latest - ids.First >= MaskWidth)
        {
            anchor = (ushort)ids.Last;
        }

        var mask = uint.MaxValue;

        if (_missingMessages != null)
        {
            for (var bit = 0; bit < MaskWidth; bit++)
            {
                if (_missingMessages[(ushort)(anchor - bit)])
                {
                    mask &= ~(1u << bit);
                }
            }
        }

        return (anchor, mask);
    }
}
