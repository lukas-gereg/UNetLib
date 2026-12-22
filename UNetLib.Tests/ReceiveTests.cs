using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class ReceiveTests
{
    [Test]
    public async Task NestedUpdate_DeliversReadySequenceBeforeReservingAnotherSlot()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced],
            MaxBufferedReceiveMessages = 1
        });
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Listener.Reply = () =>
        {
            if (peer.Listener.Deliveries == 1)
            {
                peer.Server.Update();
            }
        };

        foreach (byte id in new byte[] { 2, 1, 3 })
        {
            peer.Socket.Send(ReliablePacket(id, [0, 0, 7, 0, id, id, id], ack: 1),
                sent.RemoteEndPoint);
        }

        peer.Server.Update();

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
    }

    [Test]
    [Arguments(QosType.ReliableSequenced)]
    [Arguments(QosType.UnreliableSequenced)]
    public async Task NestedUpdates_CannotOvertakeTheNextChannel(QosType second)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced, second],
            MaxBufferedReceiveMessages = 1
        });
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 0);
        var sent = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        peer.Listener.Reply = () =>
        {
            if (peer.Listener.LastPayload[0] <= 2)
            {
                peer.Server.Update();
            }
        };

        void Send(byte packet, byte[] frame)
        {
            peer.Socket.Send(ReliablePacket(packet, frame, ack: 1), sent.RemoteEndPoint);
        }

        Send(2, [0, 0, 7, 0, 2, 2, 2]);
        Send(3, [0, 0, 7, 0, 1, 1, 1]);

        for (byte i = 1; i <= 3; i++)
        {
            var id = (byte)(i + 2);

            if (second == QosType.ReliableSequenced)
            {
                Send((byte)(id + 1), [1, 0, 7, 0, id, i, id]);
            }
            else
            {
                Send((byte)(id + 1), [1, 0, 5, i, id]);
            }
        }

        peer.Server.Update();

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2, 3, 4, 5 })).IsTrue();
        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);
    }

    [Test]
    public async Task ChannelId_UsesFullByteRangeWithoutWrapping()
    {
        var config = new ConnectionConfig
        {
            Channels = Enumerable.Repeat(QosType.Unreliable, 256).ToList()
        };

        using var peer = new Loopback(config);
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 255);

        await Assert.That((await peer.Receive())[6]).IsEqualTo((byte)255);

        peer.Server.HandleIncomingPacket([0, 1, 0, 1, 0, 111, 255, 0, 4, 42], peer.Endpoint);

        await Assert.That(peer.Listener.Payloads.Single()).IsEqualTo((byte)42);

        config.Channels.Add(QosType.Unreliable);

        await Assert.That(() => peer.CreateClient()).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    [Arguments(1, 10)]
    [Arguments(10, 1)]
    public async Task ReceiveLimit_RejectsExcessBeforeAckAcrossChannels(int messageLimit, int byteLimit)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced, QosType.ReliableFragmented],
            MaxBufferedReceiveMessages = messageLimit,
            MaxBufferedReceiveBytes = byteLimit
        });
        var client = await peer.ConnectAsync();

        // The out-of-order message and its replay use one reservation.
        for (byte packet = 1; packet <= 2; packet++)
        {
            peer.Server.HandleIncomingPacket(ReliablePacket(packet, [0, 0, 7, 0, 2, 2, 22]), peer.Endpoint);
        }

        await Assert.That(client.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        while (peer.Available > 0)
        {
            await peer.Receive();
        }

        peer.Server.HandleIncomingPacket(ReliablePacket(3, [1, 0, 9, 0, 3, 1, 0, 2, 33]), peer.Endpoint);

        var close = new DisconnectPacket();
        close.Deserialize(new LLNetworkReader(await peer.Receive()));

        await Assert.That(close.Reason).IsEqualTo(DisconnectPacket.DisconnectReason.NoResources);
        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task ReceiveLimit_GapFillAndAssemblyReturnCapacity()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced, QosType.ReliableFragmented],
            MaxBufferedReceiveMessages = 2,
            MaxBufferedReceiveBytes = 2
        });
        var client = await peer.ConnectAsync();

        client.ProcessDataPacket(
        [
            0, 0, 7, 0, 2, 2, 2,
            0, 0, 7, 0, 3, 3, 3,
            0, 0, 7, 0, 1, 1, 1
        ]);

        for (byte group = 1; group <= 2; group++)
        {
            var id = (byte)(2 + 2 * group);
            client.ProcessDataPacket([1, 0, 9, 0, id, group, 0, 2, id,
                1, 0, 9, 0, (byte)(id + 1), group, 1, 2, 99]);
        }

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2, 3, 4, 6 })).IsTrue();
    }

    [Test]
    public async Task CombinedReliableFrames_DeliverEachPayloadOnceAndAcknowledgeRetries()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = 0
        });
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 0);
        await peer.Receive();

        // Unity 5.5 sets the length flag on short reliable frames, then
        // finishes the same datagram with an ordinary frame.
        byte[] packet = [0, 1, 0, 2, 0, 111, 0, 1, 255, 255, 255, 255,
            0, 0x80, 10, 0, 1, 2, 11, 12, 1, 13,
            0, 0x80, 7, 0, 2, 1, 22,
            0, 0, 6, 0, 3, 33];
        var delivered = new List<string>();
        peer.Listener.Reply = () => delivered.Add(Convert.ToHexString(peer.Listener.LastPayload.AsSpan()));

        for (byte id = 2; id <= 3; id++)
        {
            packet[3] = id;
            peer.Server.HandleIncomingPacket(packet, peer.Endpoint);
            var ack = await peer.Receive();

            while (peer.Available > 0)
            {
                ack = await peer.Receive();
            }

            await Assert.That(ack.AsSpan(6).SequenceEqual(
                new byte[] { 0, 3, 255, 255, 255, 255 })).IsTrue();
        }

        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
        await Assert.That(string.Join(",", delivered)).IsEqualTo("0B0C,0D,16,21");
    }

    [Test]
    public async Task InvalidPackedDatagram_DoesNotCommitAcksOrFrames()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.Reliable, QosType.ReliableFragmented],
            ResendTimeout = 0
        });
        var client = await peer.ConnectAsync();

        client.SendByChannel([19], 0);
        await peer.Receive();

        byte[] valid = [0, 1, 0, 2, 0, 111, 0, 1, 255, 255, 255, 255, 0, 0, 6, 0, 1, 77];
        peer.Server.HandleIncomingPacket([.. valid, 99], peer.Endpoint);

        await Assert.That(() => peer.Server.HandleIncomingPacket(
                [.. valid, 1, 0, 9, 0, 2, 1, 2, 2, 33],
                peer.Endpoint))
            .Throws<InvalidDataException>();

        // The second length prefix cannot borrow a byte from the next frame.
        await Assert.That(() => peer.Server.HandleIncomingPacket(
                [.. valid, 0, 0x80, 9, 0, 2, 1, 22, 2, 33, 0, 0, 6, 0, 3, 44],
                peer.Endpoint))
            .Throws<InvalidDataException>();

        await Assert.That(() => peer.Server.HandleIncomingPacket(
                [.. valid, 1, 0x80, 9, 0, 2, 1, 0, 1, 33],
                peer.Endpoint))
            .Throws<InvalidDataException>();

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(0);
        await Assert.That(peer.Available).IsEqualTo(0);

        client.Update();
        var retry = await peer.Receive();

        await Assert.That(retry[^1]).IsEqualTo((byte)19);

        peer.Server.HandleIncomingPacket(valid, peer.Endpoint);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 77 })).IsTrue();
    }
}
