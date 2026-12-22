using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class ConnectionTests
{
    [Test]
    public async Task ClosedUdpDestination_DoesNotHideAnotherPeersQueuedData()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 200
        });
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        using var other = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var closed = (IPEndPoint)other.Client.LocalEndPoint!;
        other.Close();

        // Windows reports this port-unreachable error on the next receive.
        peer.Server.Send(closed, [1]);
        await Task.Delay(250);

        peer.Socket.Send(
            ReliablePacket(1, [0, 0, 6, 0, 1, 42], ack: 1),
            sent.RemoteEndPoint);

        peer.Server.Update();

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        await Assert.That(peer.Listener.Payloads.Single()).IsEqualTo((byte)42);
    }

    [Test]
    public async Task DisconnectTimeout_UsesMonotonicMillisecondsSincePing()
    {
        const int timeout = 60_000;

        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = timeout
        });
        var client = peer.CreateClient();

        var before = Environment.TickCount64;
        client.ProcessPing(new PingPacket());
        var after = Environment.TickCount64;
        await peer.Receive();
        client.UpdateAt(before + timeout - 1);

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        client.UpdateAt(after + timeout);

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);

        var disconnect = new DisconnectPacket();
        disconnect.Deserialize(new LLNetworkReader(await peer.Receive()));

        await Assert.That(disconnect.Reason).IsEqualTo(DisconnectPacket.DisconnectReason.Timeout);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CurrentSessionTraffic_RenewsTimeoutWithoutPings(bool ackOnly)
    {
        const int timeout = 60_000;

        QosType channel;
        byte[] body;
        if (ackOnly)
        {
            channel = QosType.Reliable;
            body = [0, 0, 255, 255, 255, 255];
        }
        else
        {
            channel = QosType.Unreliable;
            body = [0, 0, 4, 42];
        }

        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [channel],
            DisconnectTimeout = timeout
        });
        var client = await peer.ConnectAsync();

        var ping = Environment.TickCount64;

        while (Environment.TickCount64 == ping)
        {
            await Task.Delay(1);
        }

        peer.Server.HandleIncomingPacket([0, 1, 0, 2, 0, 111, .. body], peer.Endpoint);
        var received = Environment.TickCount64;
        client.UpdateAt(ping + timeout);

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        while (Environment.TickCount64 == received)
        {
            await Task.Delay(1);
        }

        peer.Server.HandleIncomingPacket([0, 1, 0, 2, 0, 111, .. body], peer.Endpoint); // Replay
        peer.Server.HandleIncomingPacket([0, 1, 0, 3, 0, 112, .. body], peer.Endpoint);

        if (ackOnly)
        {
            peer.Server.HandleIncomingPacket([0, 1, 0, 4, 0, 111, .. body, 99], peer.Endpoint);
        }
        else
        {
            await Assert.That(() => peer.Server.HandleIncomingPacket(
                    [0, 1, 0, 4, 0, 111, 0, 0, 9],
                    peer.Endpoint))
                .Throws<InvalidDataException>();
        }

        client.UpdateAt(received + timeout);

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
    }

    [Test]
    public async Task EmptyDatagram_DoesNotBlockTheNextPacket()
    {
        using var peer = new Loopback(QosType.Unreliable);

        peer.Accept(111);
        var ping = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Socket.Send(Array.Empty<byte>(), ping.RemoteEndPoint);
        peer.Socket.Send(ReplyToPing(ping.Buffer, 111), ping.RemoteEndPoint);

        await Assert.That(SpinWait.SpinUntil(() =>
        {
            peer.Server.Update();

            return peer.Listener.Connected != null;
        }, 1000)).IsTrue();
    }

    [Test]
    public async Task ConnectionCallback_NestedUpdateDoesNotExpireTheHandshake()
    {
        const int timeout = 60_000;

        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = timeout
        });

        peer.Listener.Initialize = () => peer.Listener.Connected!.UpdateAt(Environment.TickCount64 + timeout);

        var client = await peer.ConnectAsync();

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        client.UpdateAt(Environment.TickCount64 + timeout);

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
    }

    [Test]
    public async Task ReceiveCallback_NestedUpdateDoesNotExpireFreshTraffic()
    {
        const int timeout = 60_000;

        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Unreliable],
            DisconnectTimeout = timeout
        });
        var client = await peer.ConnectAsync();

        var ping = Environment.TickCount64;

        while (Environment.TickCount64 == ping)
        {
            await Task.Delay(1);
        }

        peer.Listener.Reply = () => client.UpdateAt(ping + timeout);
        peer.Server.HandleIncomingPacket([0, 1, 0, 1, 0, 111, 0, 0, 4, 42], peer.Endpoint);

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);
        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        client.UpdateAt(Environment.TickCount64 + timeout);

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
    }

    [Test]
    public async Task ThrowingDisconnectCallback_DoesNotInterruptOtherTimeouts()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 0
        });

        using var other = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));

        peer.Accept(111);
        peer.Accept(222, (IPEndPoint)other.Client.LocalEndPoint!);

        peer.Listener.Disconnected = () => throw new InvalidOperationException("Failed disconnect handler");

        peer.Server.Update();

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(2);

        peer.Server.Update();

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(2);
    }

    [Test]
    public async Task Stop_WithPendingRetry_DoesNotSendOnClosedSocketOrRestart()
    {
        var config = new ConnectionConfig { Channels = [QosType.Reliable], ResendTimeout = 0 };

        using var peer = new Loopback(config);

        peer.Accept(0);
        var ping = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));
        peer.Socket.Send(ReplyToPing(ping.Buffer, 0), ping.RemoteEndPoint);

        await Assert.That(SpinWait.SpinUntil(() =>
        {
            peer.Server.Update();

            return peer.Listener.Connected != null;
        }, 2000)).IsTrue();

        await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2)); // Ping response

        peer.Listener.Connected!.SendByChannel([42], 0);
        await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2)); // Original message

        peer.Server.Stop();
        peer.Server.Update();

        peer.Server.Start(0);
        peer.Server.Update();

        peer.Listener.Connected.SendByChannel([43], 0);

        await Assert.That(peer.Available).IsEqualTo(0);
        await Assert.That(peer.Listener.Connected.State)
            .IsEqualTo(UNetClient.ConnectionState.Disconnected);
    }

    [Test]
    public async Task Disconnect_ForeignClientLeavesOwningServerInControl()
    {
        using var owner = new Loopback(new ConnectionConfig());
        using var other = new Loopback(new ConnectionConfig());
        var client = await owner.ConnectAsync();

        await Assert.That(() => other.Server.Disconnect(client, DisconnectPacket.DisconnectReason.Ok))
            .Throws<ArgumentException>();

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        await Assert.That(other.Listener.Disconnections).IsEqualTo(0);
        await Assert.That(owner.Available).IsEqualTo(0);

        client.Disconnect();
        await owner.Receive();

        await Assert.That(owner.Listener.Disconnections).IsEqualTo(1);

        owner.Accept(222);
        owner.Server.HandleIncomingPacket(ReplyToPing(await owner.Receive(), 222), owner.Endpoint);

        await Assert.That(owner.Listener.Connected!.RemoteSessionId).IsEqualTo((ushort)222);
    }

    [Test]
    public async Task DisconnectSendFailure_StillRemovesClientAndStopsDelivery()
    {
        using var peer = new Loopback(QosType.ReliableSequenced);
        var endpoint = new ProbeEndpoint(peer.Endpoint);

        peer.Accept(0, endpoint);
        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 0), endpoint);
        await peer.Receive();
        var client = peer.Listener.Connected!;

        peer.Listener.Reply = () =>
        {
            endpoint.BeforeSend = () => throw new SocketException((int)SocketError.NoBufferSpaceAvailable);
            client.Disconnect();
        };

        client.ProcessDataPacket(new byte[] { 0, 0, 7, 0, 2, 2, 2, 0, 0, 7, 0, 1, 1, 1 });

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);
        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
    }
}
