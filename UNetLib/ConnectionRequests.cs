using System.Net;
using UNetLib.LLAPI.Packet;

namespace UNetLib;

// Called under the server's socket lock. Only the listener needs to keep a
// deferred decision alive. A closed session stays blocked across a restart
// on the same local port until its timeout elapses.
internal sealed class ConnectionRequests
{
    private readonly Dictionary<IPEndPoint, WeakReference<ConnectionRequest>> _pending = new();
    private readonly Dictionary<(int Port, IPEndPoint Peer, ushort Session), long> _closedSessions = new();
    private int _lastCollection;

    public void ClearPending()
    {
        _pending.Clear();
    }

    public void RememberClosed(int port, UNetClient client)
    {
        if (client.State != UNetClient.ConnectionState.Connected)
        {
            return;
        }

        var key = (port, client.RemoteEndPoint, client.RemoteSessionId);
        _closedSessions[key] = Environment.TickCount64 + client.Config.DisconnectTimeout;
    }

    public ConnectionRequest? Prepare(
        UNetServer server,
        int port,
        IPEndPoint peer,
        ConnectPacket packet,
        UNetClient? existing,
        long now)
    {
        if (_closedSessions.TryGetValue((port, peer, packet.SessionId), out var expiry) &&
            now < expiry)
        {
            return null;
        }

        PruneExpiredRequests(now);

        var prior = existing?.PendingReconnect;

        if (prior == null && _pending.TryGetValue(peer, out var entry))
        {
            entry.TryGetTarget(out prior);
        }

        ConnectionRequest? request;
        if (prior == null)
        {
            request = new ConnectionRequest(server, packet, peer);
        }
        else
        {
            request = prior.Supersede(packet);
        }

        if (request == null)
        {
            return null;
        }

        // Only a timeout can promote a replacement. A queued ping from the
        // original session can still cancel it before the end of the batch.
        if (existing != null)
        {
            existing.PendingReconnect = request;
            return null;
        }

        Register(request);
        return request;
    }

    public void Register(ConnectionRequest request)
    {
        _pending[request.RemoteEndPoint] = new WeakReference<ConnectionRequest>(request);
    }

    public bool IsCurrent(ConnectionRequest request)
    {
        return _pending.TryGetValue(request.RemoteEndPoint, out var entry) &&
            entry.TryGetTarget(out var current) && ReferenceEquals(current, request);
    }

    public bool Claim(ConnectionRequest request)
    {
        return IsCurrent(request) && _pending.Remove(request.RemoteEndPoint);
    }

    private void PruneExpiredRequests(long now)
    {
        // Weak references can only become stale after a collection.
        var collection = GC.CollectionCount(0);

        if (collection == _lastCollection)
        {
            return;
        }

        _lastCollection = collection;
        foreach (var (endpoint, pending) in _pending)
        {
            if (!pending.TryGetTarget(out _))
            {
                _pending.Remove(endpoint);
            }
        }

        foreach (var (key, expires) in _closedSessions)
        {
            if (now >= expires)
            {
                _closedSessions.Remove(key);
            }
        }
    }
}
