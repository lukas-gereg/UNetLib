using System.Net.Sockets;
using UNetLib.HLAPI;
using UNetLib.HLAPI.Messages;
using UNetLib.LLAPI;

namespace UNetLib.Tests;

public class ReliableDeliveryTests
{
    [Test]
    [Arguments(MsgType.Fragment, (short)17)]
    [Arguments(MsgType.PeerClientAuthority, (short)18)]
    public async Task ReliableSend_UsesUnityMessageId(short messageType, short expected)
    {
        using var peer = new Loopback(QosType.Reliable);

        peer.CreateClient().SendReliable(messageType, new EmptyMessage());
        var packet = await peer.Receive();

        // After the transport and reliable headers, Unity reads a little-endian size and type.
        var reader = new NetworkReader(packet) { Position = 17 };

        await Assert.That(reader.ReadUInt16()).IsEqualTo((ushort)0);
        await Assert.That(reader.ReadInt16()).IsEqualTo(expected);
    }

    [Test]
    public async Task DelayedFirstAck_RetriesSameMessageThenStops()
    {
        const int timeout = 500;
        var config = new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            DisconnectTimeout = 10000,
            ResendTimeout = timeout
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();
        client.State = UNetClient.ConnectionState.Connected;

        client.SendByChannel([42], 0);
        var original = await peer.Receive();

        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);

        await Task.Delay(timeout);
        client.Update();
        var firstRetry = await peer.Receive();

        await Assert.That(firstRetry.AsSpan(4).SequenceEqual(original.AsSpan(4))).IsTrue();

        await Task.Delay(1000);
        client.Update();

        client.ProcessAcks(1, uint.MaxValue);
        var retry = await peer.Receive();

        // Only the packet ID should change.
        await Assert.That(BitConverter.ToUInt16(retry, 2)).IsNotEqualTo(BitConverter.ToUInt16(original, 2));
        await Assert.That(retry.AsSpan(4).SequenceEqual(original.AsSpan(4))).IsTrue();

        await Task.Delay(timeout + 50);
        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task DuplicateAfterNewerMessage_IsAcknowledgedWithoutRedelivery()
    {
        using var peer = new Loopback(QosType.Reliable);
        var client = peer.CreateClient();

        foreach (byte id in new byte[] { 1, 2, 1 })
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 6, 0, id, 42 });

            // Each ACK is sent three times. Drain each batch before the next datagram.
            for (var i = 0; i < 3; i++)
            {
                var ack = await peer.Receive();

                await Assert.That(BitConverter.ToUInt32(ack, 8)).IsEqualTo(uint.MaxValue);
            }
        }

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(2);
    }

    private static async Task ExpectAck(Loopback peer, ushort anchor, uint mask)
    {
        for (var copy = 0; copy < 3; copy++)
        {
            var ack = new LLNetworkReader(await peer.Receive()) { Position = 6 };

            await Assert.That(ack.ReadUInt16()).IsEqualTo(anchor);
            await Assert.That(ack.ReadUInt32()).IsEqualTo(mask);
            await Assert.That(ack.IsAtEnd).IsTrue();
        }
    }

    [Test]
    public async Task PackedReliableFrames_ShareMasksAcrossRolloverAndRetry()
    {
        using var peer = new Loopback(QosType.Reliable, QosType.Unreliable);
        var client = peer.CreateClient();

        for (var id = 1; id <= 65519; id++)
        {
            client.PacketAcks.ReceiveMessage((ushort)id);
        }

        var frames = new LLNetworkWriter();

        for (var id = 65520; id <= 65552; id++)
        {
            frames.Write((byte)0);
            frames.Write((ushort)6);
            frames.Write((ushort)id);
            frames.Write((byte)id);
        }

        // The last frame has no ACK of its own.
        frames.Write(new byte[] { 1, 0, 4, 77 });

        for (var attempt = 0; attempt < 2; attempt++)
        {
            client.ProcessDataPacket(frames.ToArray());
            await ExpectAck(peer, 15, uint.MaxValue);
            await ExpectAck(peer, 16, uint.MaxValue);

            await Assert.That(peer.Available).IsEqualTo(0);
        }

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(35);
    }

    [Test]
    public async Task PackedReliableFrames_KeepHolesAndAcknowledgeOldRetries()
    {
        using var peer = new Loopback(QosType.Reliable);
        var client = peer.CreateClient();

        client.ProcessDataPacket([0, 0, 6, 0, 3, 33, 0, 0, 6, 0, 1, 11, 0, 0, 6, 0, 3, 33]);
        await ExpectAck(peer, 3, 0xFFFFFFFDu);

        await Assert.That(peer.Available).IsEqualTo(0);

        client.ProcessDataPacket([0, 0, 6, 0, 35, 44, 0, 0, 6, 0, 2, 22, 0, 0, 6, 0, 1, 11]);
        await ExpectAck(peer, 35, 1);
        await ExpectAck(peer, 2, uint.MaxValue);

        await Assert.That(peer.Available).IsEqualTo(0);
        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 33, 11, 44, 22 })).IsTrue();
    }

    [Test]
    public async Task LateRetryOutsideAckWindow_IsAcknowledgedEvenOnDuplicate()
    {
        using var peer = new Loopback(QosType.Reliable);
        var client = peer.CreateClient();
        client.PacketAcks.ReceiveMessage(33);

        for (var attempt = 0; attempt < 2; attempt++)
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 6, 0, 1, 42 });

            var acknowledged = false;

            for (var i = 0; i < 3; i++)
            {
                var packet = await peer.Receive();
                var reader = new LLNetworkReader(packet) { Position = 6 };
                acknowledged |= reader.ReadUInt16() == 1 && (reader.ReadUInt32() & 1) != 0;
            }

            await Assert.That(acknowledged).IsTrue();
        }

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);
        await Assert.That(client.PacketAcks.GetAcks().lastReceivedMessageId).IsEqualTo((ushort)33);
    }

    [Test]
    public async Task FailedAck_DeliversOnceAndAcknowledgesRetry()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = peer.CreateClient(endpoint);

        void ReceiveMessage()
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 6, 0, 1, 42 });
        }

        endpoint.BeforeSend = () => throw new SocketException((int)SocketError.NetworkUnreachable);
        ReceiveMessage();

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);

        while (peer.Available > 0)
        {
            await peer.Receive();
        }

        ReceiveMessage();
        var ack = await peer.Receive();

        await Assert.That(ack[7]).IsEqualTo((byte)1);
        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RepeatedMissingAck_RetriesOnceThenWaitsForTimeout(bool timerFirst)
    {
        var config = new ConnectionConfig { Channels = [QosType.Reliable], ResendTimeout = 60000 };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        client.SendByChannel([42], 0);
        client.SendByChannel([43], 0);

        await peer.Receive();
        await peer.Receive();

        if (timerFirst)
        {
            // Both messages timed out before the first gap report arrived.
            config.ResendTimeout = 0;
            client.Update();

            config.ResendTimeout = 60000;
        }

        for (int i = 0; i < 10; i++)
        {
            client.ProcessAcks(2, 0xFFFFFFFD);
        }

        var retry = await peer.Receive();

        await Assert.That(retry[^1]).IsEqualTo((byte)42);

        if (timerFirst)
        {
            await Assert.That((await peer.Receive())[^1]).IsEqualTo((byte)43);
        }

        await Assert.That(peer.Available).IsEqualTo(0);

        config.ResendTimeout = 0;
        client.Update();
        var timed = await peer.Receive();

        await Assert.That(timed[^1]).IsEqualTo((byte)42);

        client.ProcessAcks(2, uint.MaxValue);
        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }
}
