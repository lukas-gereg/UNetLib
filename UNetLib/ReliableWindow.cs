using System.Net.Sockets;

namespace UNetLib;

// All reliable channels on a peer share one 32-bit ACK mask. IDs in
// [oldest, NextId) have distinct slots, even across the 16-bit rollover.
// The client holds SendLock while accessing the window.
internal sealed class ReliableWindow(UNetClient client)
{
    private const int Width = PacketAcks.MaskWidth;
    private readonly Entry[] _slots = new Entry[Width];
    private ushort _oldest = 1;
    private long _oldestSend;

    private struct Entry
    {
        public byte[]? Frame;
        public long SentAfterPacket;
        public long LastSent;
        public long LastAttemptUpdate;

        public long QueuedAck;
        public long SizeRetryAfter;

        public bool FastRetryUsed;
        public bool SizeRejected;
    }

    public ushort NextId { get; private set; } = 1;

    private int Count
    {
        get { return (ushort)(NextId - _oldest); }
    }

    public bool Full
    {
        get { return Count == Width; }
    }

    // Called only after the socket accepted the original datagram. The copy
    // starts at the channel byte so a retry can write a fresh packet header.
    public void Commit(ReadOnlySpan<byte> frame, long sentAfterPacket, long retryUpdate)
    {
        var now = Environment.TickCount64;

        if (Count == 0)
        {
            _oldestSend = now;
        }

        _slots[NextId % Width] = new Entry
        {
            Frame = frame.ToArray(),
            SentAfterPacket = sentAfterPacket,
            LastSent = now,
            LastAttemptUpdate = retryUpdate
        };
        NextId++;
    }

    public void Report(ushort anchor, uint mask, long packet, long queuedAt = 0)
    {
        long? unseenUntil = null;

        for (int i = 0; i < Count; i++)
        {
            var id = (ushort)(_oldest + i);
            var bit = (ushort)(anchor - id);

            if (bit >= Width)
            {
                continue;
            }

            ref var entry = ref _slots[id % Width];

            // A reordered ACK must still postdate this use of the message ID.
            if (entry.Frame == null || packet <= entry.SentAfterPacket)
            {
                continue;
            }

            if ((mask & (1u << bit)) != 0)
            {
                // A queued report is a hint until normal FIFO dispatch.
                if (queuedAt != 0)
                {
                    entry.QueuedAck = queuedAt;
                }
                else
                {
                    entry = default;
                }
            }
            else if (queuedAt == 0 &&
                     !entry.FastRetryUsed &&
                     !entry.SizeRejected)
            {
                Retry(ref entry, client.Server.UpdateId, ref unseenUntil, fast: true);
            }
        }

        // Lookahead can run during the loop above. It must not move its cursor.
        if (queuedAt != 0)
        {
            return;
        }

        while (_oldest != NextId && _slots[_oldest % Width].Frame == null)
        {
            _oldest++;
        }
    }

    // As with the waiting queue, a repeated size rejection is terminal.
    // Report it to the caller so the disconnect callback runs outside SendLock.
    public bool RetryDue(long updateId, bool receiving)
    {
        var now = Environment.TickCount64;
        var timeout = client.Config.ResendTimeout;

        if (Count == 0 || now - _oldestSend < timeout)
        {
            return true;
        }

        long? unseenUntil = null;
        if (!receiving)
        {
            unseenUntil = 0;
        }

        _oldestSend = long.MaxValue;

        for (int i = 0; i < Count; i++)
        {
            ref var entry = ref _slots[(_oldest + i) % Width];

            if (entry.Frame == null)
            {
                continue;
            }

            if (now - entry.LastSent >= timeout &&
                !Retry(ref entry, updateId, ref unseenUntil))
            {
                return false;
            }

            _oldestSend = Math.Min(_oldestSend, entry.LastSent);
        }

        return true;
    }

    private bool Retry(ref Entry entry, long updateId, ref long? unseenUntil, bool fast = false)
    {
        // A failed send also consumes this message's zero-timeout attempt.
        if (client.Config.ResendTimeout == 0 &&
            updateId != 0 &&
            entry.LastAttemptUpdate >= updateId)
        {
            return true;
        }

        if (ShouldWaitForAck(ref entry, ref unseenUntil))
        {
            return true;
        }

        entry.SizeRetryAfter = 0;
        entry.LastAttemptUpdate = updateId;

        var frame = entry.Frame!;
        using var packet = client.BeginPacket(frame.Length);
        frame.CopyTo(packet.Frame);

        try
        {
            client.SendPacket(packet);

            entry.FastRetryUsed = true;
            entry.SizeRejected = false;
        }
        catch (SocketException ex)
        {
            // A failed timed send can still use the first gap report. Repeated
            // gap reports must not continuously retry a failing socket.
            if (fast)
            {
                entry.FastRetryUsed = true;
            }

            Console.WriteLine($"Retry to {client.RemoteEndPoint} failed: {ex.SocketErrorCode}");

            var tooLarge = ex.SocketErrorCode == SocketError.MessageSize;

            if (tooLarge && entry.SizeRejected)
            {
                return false;
            }

            entry.SizeRejected = tooLarge;
        }

        entry.LastSent = Environment.TickCount64;
        return true;
    }

    private bool ShouldWaitForAck(ref Entry entry, ref long? unseenUntil)
    {
        // A later datagram in this burst may confirm several gaps. A disconnect
        // callback on another peer can also make an empty socket check stale.
        // Check again before a size rejection could close this connection.
        if (entry.QueuedAck > client.Server.DequeuedBytes)
        {
            return true;
        }

        if (unseenUntil == null || (entry.SizeRejected && unseenUntil == 0))
        {
            unseenUntil = client.Server.BufferPendingDatagrams();

            if (entry.QueuedAck > client.Server.DequeuedBytes)
            {
                return true;
            }
        }

        if (entry.SizeRejected && unseenUntil > 0)
        {
            // A second size error would close the connection. First give an ACK
            // beyond read-ahead a chance, without extending the wait on each scan.
            if (entry.SizeRetryAfter == 0)
            {
                entry.SizeRetryAfter = unseenUntil.Value;
            }

            return client.Server.DequeuedBytes < entry.SizeRetryAfter;
        }

        return false;
    }
}
