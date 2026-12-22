using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class ReceiveBatchTests
{
    [Test]
    public async Task FastRetry_SkipsOnlyGapsAlreadyAcknowledgedInSameBurst()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = 60000
        });
        var client = await peer.ConnectAsync();

        for (byte i = 1; i <= 4; i++)
        {
            client.SendByChannel([i], 0);
        }

        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        for (int i = 0; i < 3; i++)
        {
            await peer.Receive();
        }

        // First report confirms 1 and 4. Only 3 is still missing after the second.
        peer.Socket.Send(ReliablePacket(1, ack: 4, mask: 0xFFFFFFF9u), sent.RemoteEndPoint);
        peer.Socket.Send(ReliablePacket(2, ack: 4, mask: 0xFFFFFFFDu), sent.RemoteEndPoint);
        peer.Server.Update();

        await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)3);
        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task ReorderedAck_MustPostdateTheOriginalSend()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = 0
        });
        var client = await peer.ConnectAsync();

        void Ack(byte packet, byte anchor)
        {
            peer.Server.HandleIncomingPacket(
                ReliablePacket(packet, ack: anchor), peer.Endpoint);
        }

        // Model the last report before ID 1 is reused. An old ACK cannot
        // refer to the new send, even if its mask matches that ID.
        Ack(10, 0);

        // An invalid trailing channel must not advance the send's reference packet.
        peer.Server.HandleIncomingPacket(ReliablePacket(99, [99]), peer.Endpoint);

        client.SendByChannel([42], 0);
        await peer.Receive();

        Ack(2, 1);
        client.Update();

        await Assert.That(peer.Available).IsGreaterThan(0);

        await peer.Receive();

        Ack(13, 0);
        Ack(12, 1); // Came after the send but arrived out of order.
        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task ContinuousTraffic_YieldsAndExpiresOnlyIdlePeers(
        bool queuedFreshData,
        bool beyondReadAhead)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Unreliable],
            DisconnectTimeout = 100
        });
        var target = await peer.ConnectAsync();

        using var busy = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var (active, serverAddress) = await peer.ConnectSocketAsync(busy, session: 222);

        const byte total = 24;
        var initial = 11;
        if (beyondReadAhead)
        {
            initial = total;
        }

        var expiredAt = -1;
        peer.Listener.Disconnected = () => expiredAt = peer.Listener.Deliveries;
        QueueContinuousTraffic(peer, busy, serverAddress, active, total, initial, beyondReadAhead);

        var expected = (int)total;
        if (queuedFreshData)
        {
            expected++;
            peer.Socket.Send(new byte[] { 0, 1, 0, 1, 0, 111, 0, 0, 4, 99 }, serverAddress);
        }

        peer.Server.Update();

        await Assert.That(peer.Listener.Deliveries).IsLessThan((int)total);

        for (int i = 0; i < total && peer.Listener.Deliveries < expected; i++)
        {
            peer.Server.Update();
        }

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(expected);
        await Assert.That(active.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        if (queuedFreshData)
        {
            await Assert.That(target.State).IsEqualTo(UNetClient.ConnectionState.Connected);
            await Assert.That(peer.Listener.Payloads[initial]).IsEqualTo((byte)99);
        }
        else
        {
            await Assert.That(target.State).IsEqualTo(UNetClient.ConnectionState.Disconnected);
            await Assert.That(expiredAt).IsLessThan((int)total);
        }
    }

    private static void QueueContinuousTraffic(
        Loopback peer,
        UdpClient busy,
        IPEndPoint serverAddress,
        UNetClient active,
        byte total,
        int initial,
        bool beyondReadAhead)
    {
        void Send(byte id)
        {
            busy.Send(
                new byte[] { 0, (byte)active.ConnectionId, 0, id, 0, 222, 0, 0, 4, id }, serverAddress);
        }

        peer.Listener.Reply = () =>
        {
            var value = peer.Listener.LastPayload[0];

            if (value == 1)
            {
                Thread.Sleep(140);
            }

            if (beyondReadAhead && value == 9)
            {
                Thread.Sleep(20);
            }

            if (value <= total - initial)
            {
                Send((byte)(value + initial));
            }
        };

        for (byte i = 1; i <= initial; i++)
        {
            Send(i);
        }

        // After the first eight deliveries the queue is full. After 16 it fits.
        if (beyondReadAhead)
        {
            peer.FillReadAhead(busy, serverAddress, 512 + 8 - initial);
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task BusyPeer_RetriesOnlyMissingMessages(bool queuedAck, bool piggyback)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable, QosType.Unreliable],
            ResendTimeout = 25
        });
        var client = await peer.ConnectAsync();

        using var busy = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var (connection, serverAddress) = await peer.ConnectSocketAsync(busy, session: 222);

        client.SendByChannel([19], 0);
        var original = await peer.Receive();

        var retriedDuringReceive = false;

        peer.Listener.Reply = () =>
        {
            if (peer.Listener.Deliveries == 1)
            {
                Thread.Sleep(60);
            }

            if (peer.Listener.Deliveries == 2)
            {
                retriedDuringReceive = peer.Available > 0;
            }
        };

        for (byte id = 1; id <= 2; id++)
        {
            var data = ReliablePacket(id, [1, 0, 4, id], session: 222, connection: connection.ConnectionId);
            busy.Send(data, serverAddress);
        }

        QueueAckCandidates(peer.Socket, serverAddress, queuedAck, piggyback);
        peer.Server.Update();

        if (piggyback)
        {
            await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
        }
        else
        {
            await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2 })).IsTrue();
        }

        await Assert.That(retriedDuringReceive).IsEqualTo(!queuedAck);

        if (queuedAck)
        {
            await Assert.That(peer.Available).IsEqualTo(0);
        }
        else
        {
            var retry = await peer.Receive();

            await Assert.That(retry.AsSpan(4).SequenceEqual(original.AsSpan(4))).IsTrue();
        }
    }

    private static void QueueAckCandidates(
        UdpClient socket,
        IPEndPoint server,
        bool queuedAck,
        bool piggyback)
    {
        if (queuedAck)
        {
            byte[]? frame = null;
            if (piggyback)
            {
                frame = [1, 0, 4, 3];
            }

            var ack = ReliablePacket(2, frame, ack: 1);
            socket.Send(ack, server);
            return;
        }

        // A previous session, a replay and a bad frame must all leave the retry due.
        socket.Send(ReliablePacket(2, ack: 1, session: 112), server);
        socket.Send(ReliablePacket(0, ack: 1), server);
        socket.Send(ReliablePacket(2, [99], ack: 1), server);
    }

    [Test]
    public async Task ZeroResendTimeout_RetriesOncePerUpdateDuringBurst()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable, QosType.Unreliable],
            ResendTimeout = 0
        });
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 0);
        var original = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        // Lose the other peer's initial handshake as well as this peer's data.
        using var other = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        peer.Accept(222, (IPEndPoint)other.Client.LocalEndPoint!);
        var ping = await other.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        var retriedData = false;
        var retriedHandshake = false;

        peer.Listener.Reply = () =>
        {
            Thread.Sleep(20);
            retriedData |= peer.Available > 0;
            retriedHandshake |= other.Available > 0;

            if (peer.Listener.Deliveries == 2)
            {
                client.SendByChannel([20], 0);
            }
        };

        for (byte id = 1; id <= 3; id++)
        {
            peer.Socket.Send(ReliablePacket(id, [1, 0, 4, id]),
                original.RemoteEndPoint);
        }

        peer.Server.Update();

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(3);
        await Assert.That(retriedData).IsTrue();
        await Assert.That(retriedHandshake).IsTrue();

        await AssertSingleRetryPerMessage(peer, other, original.Buffer, ping.Buffer);
        peer.Server.Update();

        await Assert.That(peer.Available).IsGreaterThan(0);
    }

    private static async Task AssertSingleRetryPerMessage(
        Loopback peer,
        UdpClient other,
        byte[] original,
        byte[] ping)
    {
        var retry = await peer.Receive();

        await Assert.That(retry.AsSpan(4).SequenceEqual(original.AsSpan(4))).IsTrue();

        var later = await peer.Receive();

        await Assert.That(later[^1]).IsEqualTo((byte)20);
        await Assert.That(peer.Available).IsGreaterThan(0);

        var laterRetry = await peer.Receive();

        await Assert.That(laterRetry.AsSpan(4).SequenceEqual(later.AsSpan(4))).IsTrue();

        var repeatedPing = await other.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        await Assert.That(repeatedPing.Buffer.AsSpan(5, 6).SequenceEqual(ping.AsSpan(5, 6))).IsTrue();
        await Assert.That(peer.Available).IsEqualTo(0);
        await Assert.That(other.Available).IsEqualTo(0);
    }
}
