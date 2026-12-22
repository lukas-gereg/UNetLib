using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using UNetLib.Channel;
using UNetLib.HLAPI;
using UNetLib.HLAPI.Messages;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using UNetLib.LLAPI.Utils;

namespace UNetLib;

public class UNetClient
{
    private readonly ushort _remoteConnectionId;
    private readonly ushort _sessionId;
    private readonly ushort _pingSessionId;

    private readonly ChannelSet _channels;
    private readonly SendQueue _sendQueue;

    private bool _initialized;
    private long? _lastHandshakeSend;
    private long _lastHandshakeUpdate;

    private long _lastReceiveTime;
    private long _latestPacketOrdinal = long.MinValue;
    private long _dataArrivals;
    private int _receiveDepth;
    private (long First, long Last)? _pendingAcks;

    private ushort _nextPacketId;

    public IPEndPoint RemoteEndPoint { get; }
    public ushort ConnectionId { get; }
    public ConnectionState State { get; internal set; }

    internal UNetServer Server { get; }

    internal ConnectionConfig Config
    {
        get { return Server.Config; }
    }

    internal IUNetEventListener EventListener
    {
        get { return Server.EventListener; }
    }

    internal ushort RemoteSessionId { get; }
    internal ConnectionRequest? PendingReconnect { get; set; }

    internal long LastQueuedPosition { get; set; }
    internal long ExpiryCheckAfter { get; set; }

    internal bool CanReceiveData
    {
        get { return State == ConnectionState.Connected && _initialized; }
    }

    internal PacketAcks PacketAcks { get; } = new();

    internal bool UsesAcks
    {
        get { return _channels.UsesAcks; }
    }

    internal ushort NextMessageId
    {
        get { return _sendQueue.NextMessageId; }
    }

    internal bool HasReliableWindow
    {
        get { return _sendQueue.HasReliableWindow; }
    }

    internal BaseChannel GetChannel(byte id)
    {
        return _channels[id];
    }

    public UNetClient(
        UNetServer server,
        IPEndPoint remoteEndPoint,
        ushort connectionId,
        ushort remoteConnectionId,
        ushort sessionId,
        ushort remoteSessionId)
    {
        Server = server;
        RemoteEndPoint = remoteEndPoint;
        ConnectionId = connectionId;
        _remoteConnectionId = remoteConnectionId;

        _sessionId = sessionId;
        RemoteSessionId = remoteSessionId;
        _pingSessionId = ConnectionUtils.CalculateRemoteSessionId(remoteSessionId);

        _sendQueue = new SendQueue(this);
        _channels = new ChannelSet(this);
        _lastReceiveTime = Environment.TickCount64;
    }

    internal void Update()
    {
        UpdateAt(Environment.TickCount64);
    }

    internal bool HasTimedOut(long now)
    {
        return _receiveDepth == 0 && now - _lastReceiveTime >= Config.DisconnectTimeout;
    }

    internal void UpdateAt(
        long now,
        long updateId = 0,
        bool receiving = false,
        bool allowDisconnect = true)
    {
        if (State == ConnectionState.Disconnected)
        {
            return;
        }

        // Wall-clock corrections must not age a live connection.
        if (HasTimedOut(now))
        {
            // While the server is draining UDP, a fresh ping or ACK can still be queued.
            if (allowDisconnect &&
                (!receiving || ExpiryCheckAfter <= Server.DequeuedBytes))
            {
                Server.Expire(this);
            }

            return;
        }

        RetryHandshake(now, updateId);

        bool queueHealthy;

        lock (Server.SendLock)
        {
            queueHealthy = _sendQueue.TryUpdate(updateId, receiving);
        }

        // A disconnect invokes application callbacks outside the send lock.
        if (!queueHealthy)
        {
            Disconnect(DisconnectPacket.DisconnectReason.MessageToLong);
        }
    }

    private void RetryHandshake(long now, long updateId)
    {
        if (State != ConnectionState.Handshake ||
            _lastHandshakeSend is not long sent)
        {
            return;
        }

        var delay = Math.Max(1L, Math.Min(Config.ResendTimeout, Config.DisconnectTimeout / 2));

        if (now - sent < delay)
        {
            return;
        }

        // A zero timeout allows one retry per server update.
        if (Config.ResendTimeout == 0 &&
            updateId != 0 &&
            _lastHandshakeUpdate >= updateId)
        {
            return;
        }

        _lastHandshakeUpdate = updateId;
        SendHandshake();
    }

    internal void SendHandshake()
    {
        _lastHandshakeSend = Environment.TickCount64;

        try
        {
            SendPing();
        }
        catch (SocketException ex)
        {
            Console.WriteLine($"Handshake to {RemoteEndPoint} failed: {ex.SocketErrorCode}");
        }
    }

    internal bool MatchesPeer(SystemPacket packet)
    {
        return packet.SessionId == RemoteSessionId && packet.LocalConnectionId == _remoteConnectionId;
    }

    internal bool MatchesConnection(SystemPacket packet)
    {
        return MatchesPeer(packet) &&
            packet.RemoteConnectionId == ConnectionId &&
            (packet is not PingPacket ping ||
             ping.RemoteSessionId == ConnectionUtils.CalculateRemoteSessionId(_sessionId));
    }

    internal void ProcessPing(PingPacket incomingPing)
    {
        if (State == ConnectionState.Handshake)
        {
            InitializeConnection();
        }

        if (!CanReceiveData)
        {
            return;
        }

        RecordReceive(PacketOrdinal(incomingPing.PacketId));
        SendPing(incomingPing);
    }

    private void InitializeConnection()
    {
        // Preserve Connected inside the callback, but do not acknowledge
        // data from a nested Update until initialization succeeds.
        State = ConnectionState.Connected;
        _receiveDepth++;

        try
        {
            EventListener.OnClientConnected(this);
            _initialized = true;
        }
        catch
        {
            Disconnect(DisconnectPacket.DisconnectReason.WrongOperation);
            throw;
        }
        finally
        {
            _receiveDepth--;
        }
    }

    // Unity shares a wrapping packet counter across pings and all channels.
    // Track it even when a particular sequenced channel is idle for a full wrap.
    private long PacketOrdinal(ushort id)
    {
        var latest = Volatile.Read(ref _latestPacketOrdinal);
        if (latest == long.MinValue)
        {
            return id;
        }

        return latest + unchecked((short)(id - latest));
    }

    private void RecordReceive(long ordinal)
    {
        // Duplicates and delayed packets do not extend an idle session.
        if (ordinal <= _latestPacketOrdinal)
        {
            return;
        }

        Volatile.Write(ref _latestPacketOrdinal, ordinal);
        _lastReceiveTime = Environment.TickCount64;

        PendingReconnect = null;
        ExpiryCheckAfter = 0;
    }

    // A data packet starts with connection, packet and session IDs. Unity
    // includes the ACK anchor and mask only if a reliable channel is present.
    private const int BasicHeaderSize = 6;
    internal const int ReliableHeaderSize = 12;

    private int HeaderSize
    {
        get
        {
            if (UsesAcks)
            {
                return ReliableHeaderSize;
            }

            return BasicHeaderSize;
        }
    }

    internal void ReceiveDatagram(ReadOnlySpan<byte> buffer, long queuedAt)
    {
        if (queuedAt != 0 && !_sendQueue.HasWindow)
        {
            return;
        }

        if (buffer.Length < HeaderSize ||
            BinaryPrimitives.ReadUInt16BigEndian(buffer[4..]) != RemoteSessionId)
        {
            return;
        }

        var id = BinaryPrimitives.ReadUInt16BigEndian(buffer[2..]);
        var frames = buffer[HeaderSize..];

        if (!_channels.ValidateFrames(frames) ||
            (!UsesAcks && frames.IsEmpty))
        {
            return;
        }

        if (UsesAcks)
        {
            var anchor = BinaryPrimitives.ReadUInt16BigEndian(buffer[6..]);
            var mask = BinaryPrimitives.ReadUInt32BigEndian(buffer[8..]);

            if (queuedAt != 0)
            {
                _sendQueue.PreviewAcks(anchor, mask, PacketOrdinal(id), queuedAt);
                return;
            }

            ProcessAcks(anchor, mask, id);
        }

        ProcessDataPacket(frames, id);
    }

    internal void ProcessDataPacket(ReadOnlySpan<byte> frames, ushort? packetId = null)
    {
        // Only packets with a wire ID can renew the idle timer.
        IncomingPacket packet = default;
        if (packetId is ushort id)
        {
            packet = new IncomingPacket(PacketOrdinal(id), ++_dataArrivals);
        }

        _receiveDepth++;

        try
        {
            _channels.Dispatch(frames, packet);

            if (packetId.HasValue && CanReceiveData)
            {
                RecordReceive(packet.Ordinal);
            }
        }
        finally
        {
            _receiveDepth--;

            // The datagram may have ended with an unreliable or ignored frame.
            if (_pendingAcks.HasValue)
            {
                lock (Server.SendLock)
                {
                    FlushAcks();
                }
            }
        }
    }

    internal bool SendReliablePacket(PacketLease packet)
    {
        return _sendQueue.SendReliablePacket(packet, Volatile.Read(ref _latestPacketOrdinal));
    }

    internal void ProcessAcks(ushort anchor, uint mask, ushort? packetId = null)
    {
        lock (Server.SendLock)
        {
            var packet = long.MaxValue;
            if (packetId.HasValue)
            {
                packet = PacketOrdinal(packetId.Value);
            }

            _sendQueue.ProcessAcks(anchor, mask, packet);
        }
    }

    internal void ReleaseBuffered(int length)
    {
        _channels.ReleaseBuffered(length);
    }

    internal bool ReceiveReliableMessage(
        BaseChannel channel,
        ReadOnlySpan<byte> frame,
        IncomingPacket packet,
        out long ordinal,
        out bool buffered)
    {
        var id = BinaryPrimitives.ReadUInt16BigEndian(frame[3..]);

        lock (Server.SendLock)
        {
            long? packetOrdinal = null;
            if (packet.Arrival != 0)
            {
                packetOrdinal = packet.Ordinal;
            }

            var received = PacketAcks.ReceiveMessage(id, packetOrdinal, out var acknowledge);
            ordinal = PacketAcks.GetOrdinal(id);
            buffered = received && channel.PrepareReceive(frame, ordinal);

            if (!buffered || _channels.TryReserveIncoming(channel, frame, ordinal))
            {
                if (acknowledge)
                {
                    QueueAck(ordinal, packet.MoreFrames);
                }

                return received;
            }
        }

        // Do not ACK a frame we cannot retain. Closing explicitly prevents an
        // ordered stream from waiting forever for a message that was discarded.
        Disconnect(DisconnectPacket.DisconnectReason.NoResources);
        return false;
    }

    private void QueueAck(long ordinal, bool moreFrames)
    {
        // IDs share a mask only while the whole range fits, including across rollover.
        if (_pendingAcks is { } ids &&
            (ordinal - ids.First >= PacketAcks.MaskWidth ||
             ids.Last - ordinal >= PacketAcks.MaskWidth))
        {
            FlushAcks();
        }

        if (_pendingAcks is { } pending)
        {
            _pendingAcks = (Math.Min(pending.First, ordinal), Math.Max(pending.Last, ordinal));
        }
        else
        {
            _pendingAcks = (ordinal, ordinal);
        }

        if (!moreFrames)
        {
            FlushAcks();
        }
    }

    private void FlushAcks()
    {
        var range = _pendingAcks;
        _pendingAcks = null;

        if (State == ConnectionState.Disconnected)
        {
            return;
        }

        using var batch = _sendQueue.BeginBatch();

        // A duplicate may mean our previous acknowledgement was lost.
        for (var i = 0; i < 3; i++)
        {
            using var packet = BeginPacket(0, range);

            try
            {
                SendPacket(packet);
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"ACK to {RemoteEndPoint} failed: {ex.SocketErrorCode}");
                break;
            }
        }
    }

    private ushort NextPacketId()
    {
        lock (Server.SendLock)
        {
            return _nextPacketId++;
        }
    }

    internal bool SendPacket(PacketLease packet)
    {
        return Server.TrySend(this, packet.Data);
    }

    public void Send(byte[] data)
    {
        Server.TrySend(this, data);
    }

    public void Send(LLNetworkWriter writer)
    {
        Send(writer.ToArray());
    }

    public void SendByChannel(byte[] data, byte channelId)
    {
        SendFrame(data, channelId);
    }

    private void SendFrame(ReadOnlySpan<byte> data, byte channelId)
    {
        lock (Server.SendLock)
        {
            if (State == ConnectionState.Disconnected || !Server.IsRunning)
            {
                return;
            }

            var channel = GetChannel(channelId);
            var frameLimit = Math.Min(TransportFrame.MaxLength, Config.PacketSize - HeaderSize);
            var fragmentSize = channel.ValidateSend(data.Length, frameLimit);
            _sendQueue.Send(channel, data, fragmentSize);
        }
    }

    public void SendReliable(short type, IMessageBase message)
    {
        SendByChannel(type, message, Channels.DefaultReliable);
    }

    public void SendReliable(short type, NetworkWriter networkWriter)
    {
        SendByChannel(type, networkWriter, Channels.DefaultReliable);
    }

    public void SendUnreliable(short type, IMessageBase message)
    {
        SendByChannel(type, message, Channels.DefaultUnreliable);
    }

    public void SendUnreliable(short type, NetworkWriter networkWriter)
    {
        SendByChannel(type, networkWriter, Channels.DefaultUnreliable);
    }

    public void SendByChannel(short type, IMessageBase message, byte channelId)
    {
        SendMessage(type, MessageSerializer.Serialize(message), channelId);
    }

    public void SendByChannel(short type, NetworkWriter networkWriter, byte channelId)
    {
        SendMessage(type, networkWriter.ToArray(), channelId);
    }

    private void SendMessage(short type, byte[] payload, byte channelId)
    {
        if (payload.Length > ushort.MaxValue)
        {
            throw new SocketException((int)SocketError.MessageSize);
        }

        var buffer = ArrayPool<byte>.Shared.Rent(payload.Length + 4);

        try
        {
            var frame = buffer.AsSpan(0, payload.Length + 4);
            BinaryPrimitives.WriteUInt16LittleEndian(frame, (ushort)payload.Length);
            BinaryPrimitives.WriteInt16LittleEndian(frame[2..], type);

            payload.CopyTo(frame[4..]);
            SendFrame(frame, channelId);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public void Disconnect(DisconnectPacket.DisconnectReason reason = DisconnectPacket.DisconnectReason.Ok)
    {
        Server.Disconnect(this, reason);
    }

    internal PacketLease BeginPacket(int frameLength, (long First, long Last)? acknowledge = null)
    {
        var packet = new PacketLease(HeaderSize, frameLength);
        var header = packet.Data;

        // The Unity peer uses local connection ID 1 for the game server.
        BinaryPrimitives.WriteUInt16BigEndian(header, 1);
        BinaryPrimitives.WriteUInt16BigEndian(header[2..], NextPacketId());
        BinaryPrimitives.WriteUInt16BigEndian(header[4..], _sessionId);

        if (UsesAcks)
        {
            var (anchor, mask) = PacketAcks.GetAcks(acknowledge);
            BinaryPrimitives.WriteUInt16BigEndian(header[6..], anchor);
            BinaryPrimitives.WriteUInt32BigEndian(header[8..], mask);
        }

        return packet;
    }

    internal void SendPing(PingPacket? incomingPing = null)
    {
        var packet = new PingPacket
        {
            ConnectionId = 0,
            RequestType = SystemPacket.SystemRequestType.Ping,
            PacketId = NextPacketId(),
            SessionId = _sessionId,

            LocalConnectionId = ConnectionId,
            RemoteConnectionId = _remoteConnectionId,

            SentPingTime = (uint)Environment.TickCount,
            AckPingTime = incomingPing?.SentPingTime ?? 0,

            // No local clock correction or drop-rate estimates are available.
            LocalTimeCorrection = 0,
            IntDropRate = 0,
            ExtDropRate = 0,
            RemoteSessionId = _pingSessionId
        };
        SendSystemPacket(packet);
    }

    internal void SendDisconnect(
        DisconnectPacket.DisconnectReason reason = DisconnectPacket.DisconnectReason.Ok)
    {
        var packet = new DisconnectPacket
        {
            ConnectionId = 0,
            RequestType = SystemPacket.SystemRequestType.Disconnect,
            PacketId = 0,
            SessionId = _sessionId,

            LocalConnectionId = ConnectionId,
            RemoteConnectionId = _remoteConnectionId,

            LibVersion = 16777472,
            Reason = reason
        };
        SendSystemPacket(packet);
    }

    private void SendSystemPacket(SystemPacket packet)
    {
        Send(MessageSerializer.Serialize(packet));
    }

    public enum ConnectionState
    {
        Handshake,
        Connected,
        Disconnected
    }
}
