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

    private readonly BaseChannel[] _channels;

    private readonly PacketAcks _packetAcks;

    private readonly Dictionary<ushort, (byte channelId, byte[] data)> _pendingReliableMessages = new();

    private ushort _nextMessageId = 1;

    private bool _initialized;
    private long? _lastHandshakeSend;
    private long _lastHandshakeUpdate;

    private long _lastReceiveTime;
    private long _latestPacketOrdinal = long.MinValue;
    private int _receiveDepth;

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

    internal PacketAcks PacketAcks
    {
        get { return _packetAcks; }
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

        _channels = new BaseChannel[Config.Channels.Count];

        for (byte i = 0; i < _channels.Length; i++)
        {
            var qosType = Config.GetChannelType(i);
            _channels[i] = qosType switch
            {
                QosType.Unreliable => new UnreliableChannel(this, i),
                QosType.UnreliableSequenced => new UnreliableSequencedChannel(this, i),
                QosType.Reliable => new ReliableChannel(this, i),
                QosType.ReliableFragmented => new ReliableFragmentedChannel(this, i),
                QosType.ReliableSequenced => new ReliableSequencedChannel(this, i),
                // AllCostDelivery is more or less the same as a reliable channel
                QosType.AllCostDelivery => new ReliableChannel(this, i),
                _ => throw new NotSupportedException($"QosType {qosType} is not supported!")
            };
        }

        _packetAcks = new PacketAcks(Config.IsAcksLong);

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

    internal void ReceiveDatagram(byte[] buffer)
    {
        var reader = new LLNetworkReader(buffer) { Position = 2 };
        var id = reader.ReadUInt16();

        if (reader.ReadUInt16() != RemoteSessionId)
        {
            return;
        }

        var anchor = reader.ReadUInt16();
        var mask = new uint[1];
        if (Config.IsAcksLong)
        {
            mask = new uint[2];
        }

        for (var i = 0; i < mask.Length; i++)
        {
            mask[i] = reader.ReadUInt32();
        }

        ProcessAcks(anchor, mask);
        _receiveDepth++;

        try
        {
            ProcessDataPacket(reader);
            RecordReceive(PacketOrdinal(id));
        }
        finally
        {
            _receiveDepth--;
        }
    }

    internal void ProcessDataPacket(LLNetworkReader reader)
    {
        while (reader.Position < reader.Length)
        {
            var channelId = reader.ReadByte();
            if (channelId >= _channels.Length)
            {
                Console.WriteLine($"Invalid channel ID {channelId} from {RemoteEndPoint}!");
                return;
            }

            _channels[channelId].Process(reader);
        }
    }

    internal void StoreReliableMessage(ushort messageId, byte channelId, byte[] data)
    {
        _pendingReliableMessages[messageId] = (channelId, data);
    }

    internal void ProcessAcks(ushort ackMessageId, uint[] acks)
    {
        var (messageIdsToResend, receivedIds) = _packetAcks.ReadIncomingAcks(ackMessageId, acks);

        foreach (var receivedId in receivedIds)
        {
            _pendingReliableMessages.Remove(receivedId);
        }

        if (messageIdsToResend.Count == 0)
        {
            return;
        }

        foreach (var messageId in messageIdsToResend)
        {
            if (_pendingReliableMessages.TryGetValue(messageId, out var message))
            {
                ResendPacket(message.channelId, message.data);
            }
        }
    }

    private void ResendPacket(byte channelId, byte[] data)
    {
        var writer = new LLNetworkWriter();
        BuildPacketWithPayload(writer, channelId, data);
        Send(writer);
    }

    internal void SendAcks()
    {
        for (var i = 0; i < 3; i++)
        {
            var writer = new LLNetworkWriter();
            BuildPacket(writer, 0, null);
            Send(writer);
        }
    }

    internal ushort NextPacketId()
    {
        return _nextPacketId++;
    }

    internal ushort NextMessageId()
    {
        return _nextMessageId++;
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
        _channels[channelId].Send(data);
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
            SendByChannel(frame.ToArray(), channelId);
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

    private void WritePacketHeader(LLNetworkWriter writer)
    {
        writer.Write((ushort) 1);
        writer.Write(NextPacketId());
        writer.Write(_sessionId);

        var (lastReceivedMessageId, acks) = _packetAcks.GetAcks();
        writer.Write(lastReceivedMessageId);
        writer.Write(acks[0]);

        if (Config.IsAcksLong)
        {
            writer.Write(acks[1]);
        }
    }

    internal void BuildPacket(LLNetworkWriter writer, byte channelId, byte[]? data)
    {
        WritePacketHeader(writer);

        if (data == null || data.Length == 0)
        {
            return;
        }

        writer.Write(channelId);

        _channels[channelId].Prepare(writer, data);
    }

    internal void BuildPacketWithPayload(LLNetworkWriter writer, byte channelId, byte[] payload)
    {
        WritePacketHeader(writer);
        writer.Write(channelId);
        writer.Write(payload);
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
