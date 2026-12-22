using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib;

public class UNetServer
{
    private const int MinimumBatchSize = 8;
    private const int BatchTimeMs = 16;

    private readonly Lock _socketLock = new();
    private readonly DatagramInbox _inbox = new();
    private readonly ClientRegistry _clients = new();
    private readonly ConnectionRequests _requests = new();

    private volatile UdpClient? _udpClient;
    private int _localPort;
    private int _receiveBufferSize;
    private bool _dispatchingData;
    private long _updateId;

    // Packet construction and socket calls share one reentrant lock. A nested
    // send to another peer must never wait for a second peer-specific lock.
    internal Lock SendLock
    {
        get { return _socketLock; }
    }

    internal long DequeuedBytes
    {
        get { return _inbox.DequeuedBytes; }
    }

    internal long UpdateId
    {
        get { return Volatile.Read(ref _updateId); }
    }

    public bool IsRunning
    {
        get { return _udpClient != null; }
    }

    public ConnectionConfig Config { get; }

    internal IUNetEventListener EventListener { get; }

    public UNetServer(ConnectionConfig config, IUNetEventListener eventListener)
    {
        Config = config;
        EventListener = eventListener;
    }

    public void Start(int port)
    {
        lock (_socketLock)
        {
            if (_udpClient != null)
            {
                return;
            }

            var socket = new UdpClient(port);
            _localPort = ((IPEndPoint)socket.Client.LocalEndPoint!).Port;
            _receiveBufferSize = socket.Client.ReceiveBufferSize;
            _udpClient = socket;
        }
    }

    public void Stop()
    {
        lock (_socketLock)
        {
            if (_udpClient == null)
            {
                return;
            }

            _udpClient.Close();
            _udpClient = null;
            _inbox.Clear();

            foreach (var client in _clients.Snapshot())
            {
                _requests.RememberClosed(_localPort, client);
                client.PendingReconnect = null;
                client.State = UNetClient.ConnectionState.Disconnected;
            }

            _clients.Clear();
            _requests.ClearPending();
        }
    }

    public void Update()
    {
        // The outer pump will read the next packet once the current packet
        // and any newly deliverable messages have finished dispatching.
        if (!IsRunning || _dispatchingData)
        {
            return;
        }

        var updateId = Interlocked.Increment(ref _updateId);
        var drained = PollEvents(updateId);

        // Use the same cutoff for every peer, even if a callback is slow.
        var now = Environment.TickCount64;
        var clients = TimerClients();

        if (!drained && HasExpiredClient(clients, now))
        {
            ProtectQueuedTraffic(clients, now);
        }

        foreach (var client in clients)
        {
            client.UpdateAt(now, updateId: updateId, receiving: !drained);
        }
    }

    private static bool HasExpiredClient(UNetClient[] clients, long now)
    {
        foreach (var client in clients)
        {
            if (client.HasTimedOut(now))
            {
                return true;
            }
        }

        return false;
    }

    // At a batch boundary, let already queued traffic renew an idle peer.
    // Freeze the position once so a steady stream of replays cannot extend it.
    private void ProtectQueuedTraffic(UNetClient[] clients, long now)
    {
        lock (_socketLock)
        {
            var unseenUntil = BufferPendingDatagrams();

            foreach (var peer in clients)
            {
                if (!peer.HasTimedOut(now))
                {
                    continue;
                }

                // Once the whole queue is visible, only this peer's packets
                // can renew its session. Don't wait for unrelated traffic.
                var end = unseenUntil;
                if (end == 0)
                {
                    end = peer.LastQueuedPosition;
                }

                if (peer.ExpiryCheckAfter == 0 || end < peer.ExpiryCheckAfter)
                {
                    peer.ExpiryCheckAfter = end;
                }
            }
        }
    }

    // A callback can change membership or pump Update again. Reuse an immutable
    // snapshot until membership changes, without holding the lock for callbacks.
    private UNetClient[] TimerClients()
    {
        lock (_socketLock)
        {
            return _clients.Snapshot();
        }
    }

    private UNetClient? FindClient(IPEndPoint endpoint)
    {
        lock (_socketLock)
        {
            return _clients.Find(endpoint);
        }
    }

    private bool PollEvents(long updateId)
    {
        // Check timers during long receive bursts without scanning every client
        // for every datagram. The normal end-of-update pass still handles idle timeouts.
        var interval = Math.Clamp(
            Math.Min(Config.ResendTimeout, Config.DisconnectTimeout / 2),
            1u,
            (uint)BatchTimeMs);

        var start = Environment.TickCount64;
        var nextCheck = start + interval;

        for (var count = 1; count <= DatagramInbox.Capacity; count++)
        {
            Datagram packet;

            lock (_socketLock)
            {
                if (_inbox.Dequeue(_udpClient) is not { } next)
                {
                    return true;
                }

                packet = next;
            }

            // Handlers can send or stop the server. Always dispatch outside the lock.
            Dispatch(packet);

            var now = Environment.TickCount64;

            if (count >= MinimumBatchSize && now - start >= BatchTimeMs)
            {
                break;
            }

            if (now < nextCheck)
            {
                continue;
            }

            foreach (var client in TimerClients())
            {
                client.UpdateAt(now, updateId, receiving: true, allowDisconnect: false);
            }

            nextCheck = now + interval;
        }

        return false;
    }

    private void Dispatch(Datagram packet)
    {
        try
        {
            HandleIncomingPacket(packet.Buffer, packet.Peer);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error processing packet from {packet.Peer}: {ex}");
        }
    }

    // Called under SendLock. Return zero if drained, otherwise allow up to one
    // socket receive buffer beyond read-ahead before expiring an idle client.
    internal long BufferPendingDatagrams()
    {
        while (_inbox.CanBuffer)
        {
            if (_inbox.BufferNext(_udpClient) is not { } packet)
            {
                return 0;
            }

            if (_clients.Find(packet.Peer) is not { } peer)
            {
                continue;
            }

            peer.LastQueuedPosition = _inbox.LastPosition;
            PreviewAcks(packet.Buffer, peer);
        }

        return _inbox.LastPosition + _receiveBufferSize;
    }

    private static void PreviewAcks(byte[] buffer, UNetClient peer)
    {
        if (buffer.Length < UNetClient.ReliableHeaderSize)
        {
            return;
        }

        var connectionId = BinaryPrimitives.ReadUInt16BigEndian(buffer);

        if (connectionId == 0)
        {
            return;
        }

        try
        {
            HandleDataPacket(buffer, connectionId, peer, peer.LastQueuedPosition);
        }
        catch (InvalidDataException)
        {
            // Report malformed data once, at normal dispatch.
        }
    }

    internal void HandleIncomingPacket(byte[] buffer, IPEndPoint remoteEndPoint)
    {
        if (buffer.Length < 2)
        {
            return;
        }

        var connectionId = BinaryPrimitives.ReadUInt16BigEndian(buffer);

        if (connectionId == 0)
        {
            HandleSystemPacket(new LLNetworkReader(buffer) { Position = 2 }, remoteEndPoint);
        }
        else
        {
            _dispatchingData = true;

            try
            {
                HandleDataPacket(buffer, connectionId, FindClient(remoteEndPoint));
            }
            finally
            {
                _dispatchingData = false;
            }
        }
    }

    private void HandleSystemPacket(LLNetworkReader reader, IPEndPoint remoteEndPoint)
    {
        var requestType = reader.ReadEnum<SystemPacket.SystemRequestType>();
        reader.Position = 0;

        if (requestType == SystemPacket.SystemRequestType.ConnectRequest)
        {
            var connectRequestPacket = new ConnectPacket();
            connectRequestPacket.Deserialize(reader);
            HandleConnectRequest(connectRequestPacket, remoteEndPoint);
            return;
        }

        var client = FindClient(remoteEndPoint);

        if (client == null)
        {
            return;
        }

        switch (requestType)
        {
            case SystemPacket.SystemRequestType.Disconnect:
                var disconnectPacket = new DisconnectPacket();
                disconnectPacket.Deserialize(reader);
                if (!client.MatchesConnection(disconnectPacket))
                {
                    return;
                }

                RemoveClient(client, disconnectPacket.Reason);
                break;

            case SystemPacket.SystemRequestType.Ping:
                var pingPacket = new PingPacket();
                pingPacket.Deserialize(reader);
                if (!client.MatchesConnection(pingPacket))
                {
                    return;
                }

                client.ProcessPing(pingPacket);
                break;
        }
    }

    private static void HandleDataPacket(
        byte[] buffer,
        ushort connectionId,
        UNetClient? client,
        long queuedAt = 0)
    {
        if (client != null &&
            client.ConnectionId == connectionId &&
            client.CanReceiveData)
        {
            client.ReceiveDatagram(buffer, queuedAt);
        }
    }

    private void HandleConnectRequest(ConnectPacket packet, IPEndPoint remoteEndPoint)
    {
        ConnectionRequest? request;

        lock (_socketLock)
        {
            if (_udpClient == null)
            {
                return;
            }

            var now = Environment.TickCount64;
            var existing = _clients.Find(remoteEndPoint);

            if (existing != null)
            {
                // Leave expiry to the timer pass so a queued ping can still complete the handshake.
                var timedOut = existing.HasTimedOut(now);

                if (!timedOut &&
                    existing.State == UNetClient.ConnectionState.Handshake &&
                    existing.MatchesPeer(packet))
                {
                    existing.SendHandshake();
                }

                if (!timedOut || existing.RemoteSessionId == packet.SessionId)
                {
                    return;
                }
            }

            request = _requests.Prepare(this, _localPort, remoteEndPoint, packet, existing, now);
        }

        if (request != null)
        {
            NotifyRequest(request);
        }
    }

    private void NotifyRequest(ConnectionRequest request)
    {
        try
        {
            EventListener.OnConnectionRequest(request);
        }
        catch
        {
            // Cancel only this decision. The listener may already have accepted
            // or a newer request may have arrived while it was running.
            lock (_socketLock)
            {
                _requests.Claim(request);
            }

            throw;
        }
    }

    internal void AcceptConnection(ConnectionRequest request)
    {
        UNetClient client;

        lock (_socketLock)
        {
            // Zero is reserved for system packets. Never wrap into a live ID.
            if (_clients.IsFull)
            {
                DenyConnection(request, DisconnectPacket.DisconnectReason.NoResources);
                return;
            }

            if (!_requests.Claim(request))
            {
                return;
            }

            client = _clients.Add(this, request);
        }

        client.SendHandshake();
    }

    internal void DenyConnection(ConnectionRequest request, DisconnectPacket.DisconnectReason reason)
    {
        var disconnectPacket = new DisconnectPacket
        {
            ConnectionId = 0,
            RequestType = SystemPacket.SystemRequestType.Disconnect,
            PacketId = 0,
            SessionId = request.Packet.SessionId,
            LocalConnectionId = 0,
            RemoteConnectionId = request.Packet.LocalConnectionId,
            LibVersion = 16777472,
            Reason = reason
        };

        var data = MessageSerializer.Serialize(disconnectPacket);

        lock (_socketLock)
        {
            if (_requests.Claim(request))
            {
                Send(request.RemoteEndPoint, data);
            }
        }
    }

    // Only the server's idle check can promote a waiting session. The reason
    // supplied by the application or the peer is not evidence of local expiry.
    internal void Expire(UNetClient client)
    {
        Close(client, DisconnectPacket.DisconnectReason.Timeout, client.PendingReconnect);
    }

    /// <exception cref="ArgumentException">The client belongs to another server.</exception>
    public void Disconnect(UNetClient client, DisconnectPacket.DisconnectReason reason)
    {
        ArgumentNullException.ThrowIfNull(client);

        if (client.Server != this)
        {
            throw new ArgumentException("The client belongs to another server.", nameof(client));
        }

        Close(client, reason, null);
    }

    private void Close(
        UNetClient client,
        DisconnectPacket.DisconnectReason reason,
        ConnectionRequest? reconnect)
    {
        try
        {
            client.SendDisconnect(reason);
        }
        catch (SocketException ex)
        {
            Console.WriteLine($"Disconnect notification to {client.RemoteEndPoint} failed: {ex.SocketErrorCode}");
        }
        finally
        {
            RemoveClient(client, reason, reconnect);
        }
    }

    private void RemoveClient(
        UNetClient client,
        DisconnectPacket.DisconnectReason reason,
        ConnectionRequest? reconnect = null)
    {
        lock (_socketLock)
        {
            if (client.State == UNetClient.ConnectionState.Disconnected)
            {
                return;
            }

            if (_clients.Remove(client))
            {
                _requests.RememberClosed(_localPort, client);

                // Reserve the decision before callbacks. A nested Update can
                // supersede it with a newer request from the same endpoint.
                client.PendingReconnect = null;

                if (reconnect != null)
                {
                    _requests.Register(reconnect);
                }
            }

            client.State = UNetClient.ConnectionState.Disconnected;
        }

        try
        {
            EventListener.OnClientDisconnected(client, reason);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Disconnect callback failed for {client.RemoteEndPoint}: {ex}");
        }

        if (reconnect != null)
        {
            NotifyReconnect(reconnect);
        }
    }

    private void NotifyReconnect(ConnectionRequest reconnect)
    {
        lock (_socketLock)
        {
            if (!_requests.IsCurrent(reconnect))
            {
                return;
            }
        }

        try
        {
            NotifyRequest(reconnect);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Reconnect callback failed for {reconnect.RemoteEndPoint}: {ex}");
        }
    }

    internal bool TrySend(UNetClient client, ReadOnlySpan<byte> data)
    {
        lock (_socketLock)
        {
            // Stop may have closed and reopened the socket during construction.
            if (_udpClient == null ||
                client.State == UNetClient.ConnectionState.Disconnected)
            {
                return false;
            }

            _udpClient.Send(data, client.RemoteEndPoint);
            return true;
        }
    }

    private void Send(IPEndPoint remoteEndPoint, ReadOnlySpan<byte> data)
    {
        lock (_socketLock)
        {
            _udpClient?.Send(data, remoteEndPoint);
        }
    }

    public void Send(IPEndPoint remoteEndPoint, byte[] data)
    {
        Send(remoteEndPoint, data.AsSpan());
    }
}
