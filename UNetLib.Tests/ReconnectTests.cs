using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class ReconnectTests
{
    [Test]
    [Arguments(false, DisconnectPacket.DisconnectReason.Ok)]
    [Arguments(true, DisconnectPacket.DisconnectReason.Ok)]
    [Arguments(true, DisconnectPacket.DisconnectReason.Timeout)]
    public async Task DelayedConnect_DoesNotDisplaceQueuedReliableDataAfterStall(
        bool leaveDuringDelivery,
        DisconnectPacket.DisconnectReason reason)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 60
        });

        peer.Server.HandleIncomingPacket(Request(101), peer.Endpoint);
        var current = await peer.ConnectAsync();

        if (leaveDuringDelivery)
        {
            peer.Listener.Reply = () => current.Disconnect(reason);
        }

        current.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Socket.Send(Request(101), sent.RemoteEndPoint);
        peer.Socket.Send(
            ReliablePacket(1, [0, 0, 6, 0, 1, 42], ack: 1),
            sent.RemoteEndPoint);

        await Task.Delay(100);
        peer.Server.Update();

        if (leaveDuringDelivery)
        {
            await Assert.That(current.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
        }
        else
        {
            await Assert.That(current.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        }

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 42 })).IsTrue();
        await Assert.That(peer.Listener.Requests.Count).IsEqualTo(2);

        if (leaveDuringDelivery)
        {
            peer.Server.HandleIncomingPacket(Request(222), peer.Endpoint);

            await Assert.That(peer.Listener.Requests[^1].Packet.SessionId).IsEqualTo((ushort)222);
        }
    }

    [Test]
    public async Task SlowReconnect_DoesNotAgeAnotherPeerDuringTheTimeoutScan()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 100,
            ResendTimeout = 0
        });

        using var other = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var clients = new List<(UdpClient Socket, UNetClient Client, ProbeEndpoint Endpoint)>();
        IPEndPoint server = null!;

        foreach (var socket in new[] { peer.Socket, other })
        {
            var endpoint = new ProbeEndpoint((IPEndPoint)socket.Client.LocalEndPoint!);
            var session = (ushort)(clients.Count + 1);
            var (client, address) = await peer.ConnectSocketAsync(socket, session, endpoint);
            server = address;

            client.SendByChannel([19], 0);
            await socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));
            clients.Add((socket, client, endpoint));
        }

        // Observe the actual scan order without assuming endpoint hash order.
        var first = -1;
        void RecordFirst(int index)
        {
            if (first < 0)
            {
                first = index;
            }
        }

        clients[0].Endpoint.BeforeSend = () => RecordFirst(0);
        clients[1].Endpoint.BeforeSend = () => RecordFirst(1);

        peer.Server.Update();

        await Assert.That(first).IsGreaterThanOrEqualTo(0);

        var (live, current, _) = clients[1 - first];

        byte[] Frame(byte packet)
        {
            return ReliablePacket(packet, ack: 1,
                session: current.RemoteSessionId,
                connection: current.ConnectionId);
        }

        peer.Listener.Requested = () =>
        {
            live.Send([.. Frame(2), 0, 0, 6, 0, 1, 42], server);
            Thread.Sleep(150);
        };

        await Task.Delay(150);
        clients[first].Socket.Send(Request(222), server);
        live.Send(Frame(1), server);

        peer.Server.Update();
        peer.Server.Update();

        await Assert.That(current.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 42 })).IsTrue();
    }

    [Test]
    public async Task Reconnect_NestedUpdatePreservesNewerDeferredRequest()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 60
        });
        var old = await peer.ConnectAsync();

        old.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Listener.Disconnected = () =>
        {
            peer.Socket.Send(Request(333), sent.RemoteEndPoint);
            peer.Server.Update();
        };

        await Task.Delay(100);
        peer.Socket.Send(Request(222), sent.RemoteEndPoint);

        peer.Server.Update();
        await peer.Receive(); // Timeout notification for session 111
        var latest = peer.Listener.Requests[^1];

        await Assert.That(latest.Packet.SessionId).IsEqualTo((ushort)333);

        latest.Accept();
        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 333), peer.Endpoint);

        await Assert.That(peer.Listener.Connected!.RemoteSessionId).IsEqualTo((ushort)333);
    }

    [Test]
    public async Task FreshConnect_ExpiresOldSessionWithoutAnExtraUpdate()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 50
        });
        var old = await peer.ConnectAsync();

        old.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Listener.Requested = () => peer.Listener.Requests[^1].Accept();
        await Task.Delay(80);

        peer.Socket.Send(Request(222), sent.RemoteEndPoint);
        peer.Server.Update();

        await Assert.That(old.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        await Assert.That(peer.Listener.Requests.Count).IsEqualTo(2);

        var disconnect = await peer.Receive();

        await Assert.That(disconnect[2]).IsEqualTo((byte)SystemPacket.SystemRequestType.Disconnect);

        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 222), peer.Endpoint);

        await Assert.That(peer.Listener.Connected!.RemoteSessionId).IsEqualTo((ushort)222);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReusedSessionAfterTimeout_RejectsOldPayloadAndAck(bool restart)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 60,
            ResendTimeout = 0
        });
        var old = await peer.ConnectAsync();

        old.SendByChannel([88], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        if (restart)
        {
            peer.Server.Stop();
        }
        else
        {
            old.Disconnect();
            await peer.Receive();
        }

        await Task.Delay(100);

        if (restart)
        {
            peer.Server.Start(sent.RemoteEndPoint.Port);
        }

        var current = await peer.ConnectAsync();

        current.SendByChannel([99], 0);
        await peer.Receive(); // Drop the new message. Only the old message was acknowledged.

        peer.Server.HandleIncomingPacket(
            [
                0, (byte)old.ConnectionId, 0, 1, 0, 111,
                0, 1, 255, 255, 255, 255,
                0, 0, 6, 0, 1, 44
            ],
            peer.Endpoint);

        peer.Server.HandleIncomingPacket(
            [
                0, (byte)current.ConnectionId, 0, 1, 0, 111,
                0, 0, 255, 255, 255, 255,
                0, 0, 6, 0, 1, 55
            ],
            peer.Endpoint);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 55 })).IsTrue();

        while (peer.Available > 0)
        {
            await peer.Receive(); // ACKs for the incoming message
        }

        current.Update();

        await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)99);
    }

    [Test]
    public async Task Restart_AdvancesPastBothActiveAndReleasedConnectionIds()
    {
        using var peer = new Loopback(QosType.Reliable);
        using var other = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var old = await peer.ConnectAsync();

        var endpoint = (IPEndPoint)other.Client.LocalEndPoint!;
        peer.Accept(222, endpoint);
        await other.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        old.Disconnect();
        await peer.Receive();

        peer.Server.Stop();
        peer.Server.Start(0);

        peer.Accept(333);
        peer.Accept(444, endpoint);

        var ping = new PingPacket();
        ping.Deserialize(new LLNetworkReader(await peer.Receive()));

        await Assert.That(ping.LocalConnectionId).IsEqualTo((ushort)3);

        ping.Deserialize(new LLNetworkReader(
            (await other.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2))).Buffer));

        await Assert.That(ping.LocalConnectionId).IsEqualTo((ushort)4);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task DelayedConnectAfterDisconnect_DoesNotBlockNewSession(
        bool closeDuringCallback,
        bool restart)
    {
        using var peer = new Loopback(QosType.Reliable);

        if (closeDuringCallback)
        {
            peer.Listener.Initialize = () => peer.Listener.Connected!.Disconnect();
        }

        peer.Accept(111);
        var ping = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Server.HandleIncomingPacket(ReplyToPing(ping.Buffer, 111), peer.Endpoint);
        await peer.Receive();

        peer.Listener.Initialize = null;

        if (restart)
        {
            peer.Server.Stop();
            peer.Server.Start(ping.RemoteEndPoint.Port);
        }
        else if (!closeDuringCallback)
        {
            peer.Listener.Connected!.Disconnect();
            await peer.Receive();
        }

        peer.Listener.Requested = () => peer.Listener.Requests[^1].Accept();

        foreach (ushort session in new ushort[] { 111, 222 })
        {
            peer.Server.HandleIncomingPacket(Serialize(new ConnectPacket
            {
                RequestType = SystemPacket.SystemRequestType.ConnectRequest,
                SessionId = session,
                LocalConnectionId = 1
            }), peer.Endpoint);
        }

        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 222), peer.Endpoint);

        await Assert.That(peer.Listener.Connected!.RemoteSessionId).IsEqualTo((ushort)222);
        await Assert.That(peer.Listener.Requests.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Reconnect_IgnoresPreviousSessionAckAndPayload()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = 0
        });
        var endpoint = peer.Endpoint;
        var old = await peer.ConnectAsync(session: 0x1234);

        old.SendByChannel([4], 0);
        await peer.Receive();

        old.Disconnect();
        await peer.Receive();

        var current = await peer.ConnectAsync(session: 0x5678);

        // Model the eventual reuse of an ID even though the allocator rotates IDs.
        var id = (byte)current.ConnectionId;
        current.SendByChannel([5], 0);
        await peer.Receive();

        var stale = ReliablePacket(1, ack: 1, session: 0x1234, connection: id);
        peer.Server.HandleIncomingPacket(stale, endpoint);
        current.Update();

        await Assert.That(peer.Available).IsGreaterThan(0);

        var retry = await peer.Receive();

        await Assert.That(retry[^1]).IsEqualTo((byte)5);

        peer.Server.HandleIncomingPacket([.. stale, 0, 0, 6, 0, 1, 99], endpoint);

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(0);

        peer.Server.HandleIncomingPacket(
            ReliablePacket(2, ack: 1, session: 0x5678, connection: id),
            endpoint);
        current.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }
}
