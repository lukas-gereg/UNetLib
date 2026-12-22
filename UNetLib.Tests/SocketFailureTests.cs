using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class SocketFailureTests
{
    [Test]
    [Arguments(0)]
    [Arguments(500)]
    public async Task QueuedSocketFailure_DuplicateAcksCannotRepeatTheSendInOneUpdate(int timeout)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = (uint)timeout
        });
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = await peer.ConnectAsync(endpoint: endpoint);

        for (byte id = 1; id <= 34; id++)
        {
            client.SendByChannel([id], 0);
        }

        var first = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        for (int i = 1; i < 32; i++)
        {
            await peer.Receive();
        }

        var attempts = 0;

        void Fail()
        {
            attempts++;
            endpoint.BeforeSend = Fail;
            throw new SocketException((int)SocketError.NetworkUnreachable);
        }

        endpoint.BeforeSend = Fail;

        var ack = ReliablePacket(1, ack: 32);
        peer.Socket.Send(ack, first.RemoteEndPoint);
        peer.Server.Update();

        await Assert.That(attempts).IsEqualTo(1);

        for (var i = 0; i < 64; i++)
        {
            peer.Socket.Send(ack, first.RemoteEndPoint);
        }

        peer.Server.Update();

        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(peer.Available).IsEqualTo(0);

        endpoint.BeforeSend = null;

        peer.Server.Update();

        for (byte id = 33; id <= 34; id++)
        {
            await Assert.That((await peer.Receive()).AsSpan(15).SequenceEqual(
                new byte[] { 0, id, id })).IsTrue();
        }

        // The socket retry of 33 already used its turn. Only 34 was newly sent.
        if (timeout == 0)
        {
            await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)34);
        }

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    [Arguments(1, false)]
    [Arguments(1, true)]
    [Arguments(32, false)]
    [Arguments(32, true)]
    public async Task PartialSizeError_PreservesFragmentProgressOrClosesPeer(
        int prefix,
        bool persistent)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            FragmentSize = 1,
            ResendTimeout = 60000
        });
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = await peer.ConnectAsync(endpoint: endpoint);

        static void Fail()
        {
            throw new SocketException((int)SocketError.MessageSize);
        }

        // Fail either during the original call or when an ACK reopens a full window.
        if (prefix == 1)
        {
            endpoint.BeforeSend = () => endpoint.BeforeSend = Fail;
        }

        var payload = Enumerable.Range(1, prefix + 2).Select(i => (byte)i).ToArray();
        client.SendByChannel(payload, 0);
        Array.Clear(payload);

        client.SendByChannel([99], 0);

        for (int i = 0; i < prefix; i++)
        {
            await peer.Receive();
        }

        if (prefix == 32)
        {
            endpoint.BeforeSend = Fail;
        }

        client.ProcessAcks((ushort)prefix, uint.MaxValue);

        await Assert.That(peer.Available).IsEqualTo(0);

        // Either reject the same fragment twice or fail once on each of two fragments.
        if (persistent)
        {
            endpoint.BeforeSend = Fail;
        }
        else
        {
            endpoint.BeforeSend = () => endpoint.BeforeSend = Fail;
        }

        peer.Server.Update();

        var packet = await peer.Receive();

        if (persistent)
        {
            var close = new DisconnectPacket();
            close.Deserialize(new LLNetworkReader(packet));

            await Assert.That(close.Reason).IsEqualTo(DisconnectPacket.DisconnectReason.MessageToLong);
            await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        }
        else
        {
            var first = (byte)(prefix + 1);
            var last = (byte)(prefix + 2);

            await Assert.That(packet.AsSpan(15).SequenceEqual(
                new byte[] { 0, first, 1, (byte)prefix, last, first })).IsTrue();
            await Assert.That(peer.Available).IsEqualTo(0);

            peer.Server.Update();

            await Assert.That((await peer.Receive()).AsSpan(15).SequenceEqual(
                new byte[] { 0, last, 1, first, last, last })).IsTrue();
            await Assert.That((await peer.Receive()).AsSpan(15).SequenceEqual(
                new byte[] { 0, (byte)(last + 1), 2, 0, 1, 99 })).IsTrue();
        }

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RepeatedSizeError_OnRetransmitRecoversOrClosesPeer(bool persistent)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = 0
        });
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = await peer.ConnectAsync(endpoint: endpoint);

        client.SendByChannel([42], 0);
        client.SendByChannel([43], 0);

        await peer.Receive();
        await peer.Receive();

        static void Fail()
        {
            throw new SocketException((int)SocketError.MessageSize);
        }

        endpoint.BeforeSend = Fail;
        client.ProcessAcks(2, 0xFFFFFFFD); // First rejection on the fast retry of ID 1.

        if (persistent)
        {
            endpoint.BeforeSend = Fail;
        }

        peer.Server.Update();

        if (persistent)
        {
            await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);

            var close = new DisconnectPacket();
            close.Deserialize(new LLNetworkReader(await peer.Receive()));

            await Assert.That(close.Reason).IsEqualTo(DisconnectPacket.DisconnectReason.MessageToLong);
            await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        }
        else
        {
            await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)42);

            // A successful retry separates two independent size failures.
            endpoint.BeforeSend = Fail;
            peer.Server.Update();
            peer.Server.Update();

            await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)42);

            client.ProcessAcks(2, uint.MaxValue);

            await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        }

        peer.Server.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task RepeatedSizeError_ChecksForAckThatArrivedDuringAnotherPeersDisconnect()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 150,
            ResendTimeout = 0
        });

        using var idle = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        peer.Accept(222, (IPEndPoint)idle.Client.LocalEndPoint!);
        await idle.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));
        await Task.Delay(200);

        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = await peer.ConnectAsync(endpoint: endpoint);

        client.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        static void Fail()
        {
            throw new SocketException((int)SocketError.MessageSize);
        }

        endpoint.BeforeSend = Fail;
        client.ProcessAcks(1, 0xFFFFFFFE);

        peer.Listener.Disconnected = () =>
        {
            // The socket was empty when Update finished polling. The ACK arrives
            // before the next peer's retry, while the idle peer is closing.
            peer.Socket.Send(new byte[] { 0, (byte)client.ConnectionId, 0, 1, 0, 111, 0, 1,
                255, 255, 255, 255, 0, 0, 6, 0, 1, 42 }, sent.RemoteEndPoint);
        };

        endpoint.BeforeSend = Fail;

        peer.Server.Update();

        endpoint.BeforeSend = null;
        peer.Server.Update();

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        await Assert.That(peer.Listener.Payloads.Single()).IsEqualTo((byte)42);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RepeatedSizeError_ChecksForAckBeyondReadAhead(bool acknowledged)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable, QosType.Unreliable],
            ResendTimeout = 0
        });
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = await peer.ConnectAsync(endpoint: endpoint);

        client.SendByChannel([42], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));
        var attempts = 0;

        void Fail()
        {
            attempts++;
            throw new SocketException((int)SocketError.MessageSize);
        }

        endpoint.BeforeSend = Fail;
        client.ProcessAcks(1, 0xFFFFFFFE);
        endpoint.BeforeSend = Fail;

        using var busy = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));

        peer.Listener.Reply = () => Thread.Sleep(20); // Trigger a timer check after the first packet.
        peer.Socket.Send(ReliablePacket(1, [1, 0, 4, 17]),
            sent.RemoteEndPoint);
        peer.FillReadAhead(busy, sent.RemoteEndPoint, 512);

        if (acknowledged)
        {
            peer.Socket.Send(ReliablePacket(2, ack: 1), sent.RemoteEndPoint);
        }

        for (int i = 0; i < 5; i++)
        {
            peer.Server.Update();
        }

        if (acknowledged)
        {
            await Assert.That(attempts).IsEqualTo(1);
            await Assert.That(peer.Listener.Disconnections).IsEqualTo(0);
            await Assert.That(peer.Available).IsEqualTo(0);
        }
        else
        {
            await Assert.That(attempts).IsEqualTo(2);
            await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        }
    }

    [Test]
    [Arguments(SocketError.NetworkUnreachable, false)]
    [Arguments(SocketError.MessageSize, false)]
    [Arguments(SocketError.NetworkUnreachable, true)]
    public async Task ZeroResendTimeout_FailedAttemptAlsoCountsForThisUpdate(
        SocketError error,
        bool fast)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable, QosType.Unreliable],
            ResendTimeout = 0
        });
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = await peer.ConnectAsync(endpoint: endpoint);

        client.SendByChannel([19], 0);
        var original = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));
        var attempts = 0;

        void Fail()
        {
            if (++attempts < 2)
            {
                endpoint.BeforeSend = Fail;
            }

            throw new SocketException((int)error);
        }

        endpoint.BeforeSend = Fail;

        peer.Listener.Reply = () => Thread.Sleep(20);

        for (byte id = 1; id <= 3; id++)
        {
            ushort anchor = 0;
            if (fast || id > 1)
            {
                anchor = 1;
            }

            var packet = ReliablePacket(id, [1, 0, 4, id], ack: anchor, mask: 0xFFFFFFFEu);
            peer.Socket.Send(packet, original.RemoteEndPoint);
        }

        peer.Server.Update();

        await Assert.That(attempts).IsEqualTo(1);
        await Assert.That(peer.Available).IsEqualTo(0);

        endpoint.BeforeSend = null;
        peer.Server.Update();

        await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)19);
        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
        await Assert.That(peer.Available).IsEqualTo(0);
    }
}
