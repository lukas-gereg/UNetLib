using System.Net;

namespace UNetLib;

// All access is under the server's socket lock. Keeping endpoint lookup, ID
// allocation and timer snapshots together makes membership changes atomic.
internal sealed class ClientRegistry
{
    private readonly Dictionary<IPEndPoint, UNetClient> _clients = new();
    private readonly HashSet<ushort> _activeIds = [];
    private UNetClient[]? _snapshot;
    private ushort _nextId = 1;

    public bool IsFull
    {
        get { return _activeIds.Count == ushort.MaxValue; }
    }

    public UNetClient? Find(IPEndPoint peer)
    {
        return _clients.GetValueOrDefault(peer);
    }

    // Callbacks can change membership while the server is iterating this array.
    public UNetClient[] Snapshot()
    {
        return _snapshot ??= _clients.Values.ToArray();
    }

    public UNetClient Add(UNetServer server, ConnectionRequest request)
    {
        var packet = request.Packet;
        var session = (ushort) Random.Shared.Next(1, ushort.MaxValue);

        while (_activeIds.Contains(_nextId))
        {
            AdvanceId();
        }

        var client = new UNetClient(server, request.RemoteEndPoint, _nextId, packet.LocalConnectionId,
            session, packet.SessionId);

        _activeIds.Add(_nextId);
        AdvanceId();
        _clients[request.RemoteEndPoint] = client;
        _snapshot = null;
        return client;
    }

    private void AdvanceId()
    {
        if (_nextId == ushort.MaxValue)
        {
            _nextId = 1;
        }
        else
        {
            _nextId++;
        }
    }

    public bool Remove(UNetClient client)
    {
        // A callback for an old connection must never remove its replacement.
        if (!ReferenceEquals(Find(client.RemoteEndPoint), client))
        {
            return false;
        }

        _clients.Remove(client.RemoteEndPoint);
        _activeIds.Remove(client.ConnectionId);
        _snapshot = null;
        return true;
    }

    public void Clear()
    {
        // Keep the ID cursor across restarts to avoid immediately reusing an old ID.
        _clients.Clear();
        _activeIds.Clear();
        _snapshot = null;
    }
}
