using System.Net.Sockets;
using UNetLib.Channel;

namespace UNetLib;

// All channels share a send window. A frame can wait for an ACK, or be
// deferred by a nested send until the outer operation has committed its IDs.
// The caller holds Server.SendLock throughout each operation.
internal sealed class SendQueue(UNetClient client)
{
    private readonly record struct QueuedFrame(BaseChannel Channel, byte[] Data, ushort FragmentSize);

    private ReliableWindow? _window;
    private Queue<QueuedFrame>? _waitingFrames;
    private Queue<QueuedFrame>? _deferredFrames;
    private (long Update, bool TooLarge)? _failedQueuedSend;
    private BufferUsage _outgoing;
    private bool _sending;

    private UNetServer Server
    {
        get { return client.Server; }
    }

    private bool CanSend
    {
        get { return client.State != UNetClient.ConnectionState.Disconnected && Server.IsRunning; }
    }

    public ushort NextMessageId
    {
        get { return _window?.NextId ?? 1; }
    }

    public bool HasReliableWindow
    {
        get { return _window?.Full != true; }
    }

    public bool HasWindow
    {
        get { return _window != null; }
    }

    public void Send(BaseChannel channel, ReadOnlySpan<byte> data, ushort fragmentSize)
    {
        if (_sending)
        {
            ReserveFrame(data.Length);
            (_deferredFrames ??= new()).Enqueue(new QueuedFrame(channel, data.ToArray(), fragmentSize));
            return;
        }

        using var batch = BeginBatch();

        if (!channel.IsReliable)
        {
            channel.TrySend(data, fragmentSize);
            return;
        }

        SubmitReliable(channel, data, fragmentSize);
    }

    private void ReserveFrame(int length)
    {
        var config = client.Config;

        if (!_outgoing.TryReserve(length, config.MaxQueuedMessages, config.MaxQueuedBytes))
        {
            throw new SocketException((int)SocketError.NoBufferSpaceAvailable);
        }
    }

    private void SubmitReliable(BaseChannel channel, ReadOnlySpan<byte> data, ushort fragmentSize)
    {
        var canSend = _waitingFrames is not { Count: > 0 } && HasReliableWindow;
        var multipleFragments = fragmentSize != 0 && data.Length > fragmentSize;

        if (canSend && !multipleFragments)
        {
            channel.TrySend(data, fragmentSize);
            return;
        }

        // A multi-fragment frame can pause after any datagram. Reserve space
        // for its entire payload before committing the first fragment.
        ReserveFrame(data.Length);
        var queued = false;

        try
        {
            if (canSend && TryStartFragments(channel, data, fragmentSize))
            {
                return;
            }

            (_waitingFrames ??= new()).Enqueue(new QueuedFrame(channel, data.ToArray(), fragmentSize));
            queued = true;
        }
        finally
        {
            if (!queued)
            {
                _outgoing.Release(data.Length);
            }
        }
    }

    private bool TryStartFragments(BaseChannel channel, ReadOnlySpan<byte> data, ushort fragmentSize)
    {
        try
        {
            return channel.TrySend(data, fragmentSize);
        }
        catch (SocketException ex) when (
            channel is ReliableFragmentedChannel { HasPartialSend: true })
        {
            // Only a group that has already started belongs to the queue.
            // A failure on the first fragment still reaches the caller.
            _failedQueuedSend = (Server.UpdateId, ex.SocketErrorCode == SocketError.MessageSize);
            return false;
        }
    }

    public bool SendReliablePacket(PacketLease packet, long sentAfter)
    {
        if (!client.SendPacket(packet))
        {
            return false;
        }

        // A successful fragment clears only its own failure. With zero
        // timeout this update must not immediately resend the same fragment.
        long retryUpdate = 0;
        if (_failedQueuedSend.HasValue)
        {
            retryUpdate = Server.UpdateId;
            _failedQueuedSend = null;
        }

        _window ??= new ReliableWindow(client);
        _window.Commit(packet.Frame, sentAfter, retryUpdate);
        return true;
    }

    public void PreviewAcks(ushort anchor, uint mask, long packet, long queuedAt)
    {
        _window?.Report(anchor, mask, packet, queuedAt);
    }

    public void ProcessAcks(ushort anchor, uint mask, long packet)
    {
        if (_window == null && _waitingFrames is not { Count: > 0 })
        {
            return;
        }

        using var batch = BeginBatch();
        _window?.Report(anchor, mask, packet);
        FlushWaitingFrames();
    }

    // False means repeated size errors. The caller disconnects outside the lock.
    public bool TryUpdate(long updateId, bool receiving)
    {
        using var batch = BeginBatch();
        return FlushWaitingFrames(updateId) && _window?.RetryDue(updateId, receiving) != false;
    }

    // ACKs can open the window, but only a later Update retries a socket
    // failure. A burst of ACKs must not keep submitting the same datagram.
    private bool FlushWaitingFrames(long? updateId = null)
    {
        if (_waitingFrames == null || !HasReliableWindow)
        {
            return true;
        }

        if (_failedQueuedSend is { } failure &&
            (updateId == null || (updateId != 0 && updateId <= failure.Update)))
        {
            return true;
        }

        while (HasReliableWindow && _waitingFrames.TryPeek(out var frame))
        {
            try
            {
                if (!frame.Channel.TrySend(frame.Data, frame.FragmentSize))
                {
                    break;
                }
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"Queued send to {client.RemoteEndPoint} failed: {ex.SocketErrorCode}");

                var tooLarge = ex.SocketErrorCode == SocketError.MessageSize;

                if (tooLarge && _failedQueuedSend is { TooLarge: true })
                {
                    return false;
                }

                _failedQueuedSend = (Server.UpdateId, tooLarge);
                return true;
            }

            _failedQueuedSend = null; // An empty frame has no reliable ID to commit.
            _waitingFrames.Dequeue();
            _outgoing.Release(frame.Data.Length);
        }

        return true;
    }

    private void DrainDeferredFrames()
    {
        if (_deferredFrames == null)
        {
            return;
        }

        while (_deferredFrames.TryDequeue(out var frame))
        {
            if (frame.Channel.IsReliable && CanSend)
            {
                // Transfer the existing reservation to the reliable FIFO.
                (_waitingFrames ??= new()).Enqueue(frame);

                if (_waitingFrames.Count == 1)
                {
                    FlushWaitingFrames();
                }

                continue;
            }

            _outgoing.Release(frame.Data.Length);

            if (!CanSend)
            {
                continue;
            }

            try
            {
                frame.Channel.TrySend(frame.Data, frame.FragmentSize);
            }
            catch (SocketException ex)
            {
                // The nested caller already returned. Continue with the remaining frames.
                Console.WriteLine($"Deferred send to {client.RemoteEndPoint} failed: {ex.SocketErrorCode}");
            }
        }
    }

    public SendBatch BeginBatch()
    {
        return new(this);
    }

    internal readonly ref struct SendBatch
    {
        private readonly SendQueue? _owner;

        public SendBatch(SendQueue queue)
        {
            if (!queue._sending)
            {
                _owner = queue;
                queue._sending = true;
            }
        }

        public void Dispose()
        {
            if (_owner == null)
            {
                return;
            }

            try
            {
                _owner.DrainDeferredFrames();
            }
            finally
            {
                _owner._sending = false;
            }
        }
    }
}
