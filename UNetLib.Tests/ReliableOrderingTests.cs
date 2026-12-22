using System.Net;
using UNetLib.HLAPI;
using UNetLib.LLAPI;

namespace UNetLib.Tests;

public class ReliableOrderingTests
{
    [Test]
    public async Task SequencedGapAcrossWrap_DeliversBufferedMessagesInOrder()
    {
        var listener = new Listener();
        var server = new UNetServer(
            new ConnectionConfig { Channels = [QosType.ReliableSequenced] },
            listener);
        var client = new UNetClient(server, new IPEndPoint(IPAddress.Loopback, 1), 1, 1, 1, 1);

        void Receive(int id)
        {
            var writer = new LLNetworkWriter();
            writer.Write((byte)0);
            writer.Write((ushort)7);
            writer.Write((ushort)id);
            writer.Write((byte)id);
            writer.Write((byte)id);

            client.ProcessDataPacket(writer.ToArray());
        }

        for (var id = 1; id <= 253; id++)
        {
            Receive(id);
        }

        Receive(255);
        Receive(256);
        Receive(257);

        await Assert.That(listener.Deliveries).IsEqualTo(253);

        Receive(254);
        Receive(258);

        await Assert.That(listener.Payloads.SequenceEqual(
            Enumerable.Range(1, 258).Select(i => (byte)i))).IsTrue();
    }

    [Test]
    [Arguments(32768)]
    [Arguments(40000)]
    public async Task LargeFirstId_AcknowledgesOnlyDeliveredMessages(int id)
    {
        var acks = new PacketAcks();
        var received = acks.ReceiveMessage((ushort)id);
        var (anchor, mask) = acks.GetAcks((id, id));

        await Assert.That(received).IsTrue();
        await Assert.That(anchor).IsEqualTo((ushort)id);
        await Assert.That(mask).IsEqualTo(1u);

        await Assert.That(acks.ReceiveMessage((ushort)id)).IsFalse();
        await Assert.That(acks.ReceiveMessage((ushort)(id - 1))).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedDatagram_CannotReplaceReusedReliableId(bool sequenced)
    {
        var listener = new Listener();
        var channel = QosType.Reliable;
        if (sequenced)
        {
            channel = QosType.ReliableSequenced;
        }

        var config = new ConnectionConfig { Channels = [channel] };
        var server = new UNetServer(config, listener);
        var client = new UNetClient(server, new IPEndPoint(IPAddress.Loopback, 1), 1, 1, 1, 1);

        void Receive(int id, ushort packet, byte value)
        {
            byte[] frame;
            if (sequenced)
            {
                frame = [0, 0, 7, (byte)(id >> 8), (byte)id, (byte)id, value];
            }
            else
            {
                frame = [0, 0, 6, (byte)(id >> 8), (byte)id, value];
            }

            client.ProcessDataPacket(frame, packet);
        }

        // Each datagram carries up to 32 messages. Packet IDs have not wrapped.
        Receive(1, 1, 11);
        for (int id = 2; id <= 65536; id++)
        {
            Receive(id, (ushort)((id - 1) / 32 + 1), 42);

            if (id == 32770)
            {
                Receive(1, 1, 11);
            }
        }

        Receive(65538, 2050, 55);
        Receive(1, 1, 11); // Must not fill a gap in the new generation.
        Receive(65537, 2049, 99);

        await Assert.That(listener.Deliveries).IsEqualTo(65538);
        await Assert.That(listener.Payloads.Count(v => v == 11)).IsEqualTo(1);
        await Assert.That(listener.Payloads.Count(v => v == 99)).IsEqualTo(1);

        if (sequenced)
        {
            await Assert.That(listener.Payloads[^1]).IsEqualTo((byte)55);
        }
    }

    [Test]
    public async Task FullWrap_DoesNotTreatDuplicateAsOldMissingMessage()
    {
        var acks = new PacketAcks();

        for (var id = 2; id <= 65536; id++)
        {
            acks.ReceiveMessage((ushort)id);
        }

        await Assert.That(acks.ReceiveMessage(1)).IsTrue();
        await Assert.That(acks.GetAcks().mask).IsEqualTo(uint.MaxValue);
        await Assert.That(acks.ReceiveMessage(1)).IsFalse();
    }

    [Test]
    public async Task SequencedGapAcrossTwoCycles_PreservesOrder()
    {
        var listener = new Listener();
        var server = new UNetServer(
            new ConnectionConfig { Channels = [QosType.ReliableSequenced] },
            listener);
        var client = new UNetClient(server, new IPEndPoint(IPAddress.Loopback, 1), 1, 1, 1, 1);

        void Send(int id)
        {
            client.ProcessDataPacket(new byte[]
                { 0, 0, 7, (byte)(id >> 8), (byte)id, (byte)id, (byte)(id % 251) });
        }

        Send(257);

        for (var id = 2; id <= 514; id++)
        {
            if (id != 257)
            {
                Send(id);
            }
        }

        await Assert.That(listener.Deliveries).IsEqualTo(0);

        Send(1);

        var expected = Enumerable.Range(1, 514).Select(i => (byte)(i % 251));

        await Assert.That(listener.Payloads.SequenceEqual(expected)).IsTrue();
    }

    [Test]
    public async Task HalfRangeAfterWrap_WaitsForUnambiguousRetry()
    {
        using var peer = new Loopback(QosType.Reliable);
        var client = peer.CreateClient();

        for (int id = 1; id <= 65536; id++)
        {
            client.PacketAcks.ReceiveMessage((ushort)id);
        }

        void ReceiveJump()
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 6, 128, 0, 42 });
        }

        ReceiveJump();

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(0);
        await Assert.That(peer.Available).IsEqualTo(0);

        client.PacketAcks.ReceiveMessage(1);
        ReceiveJump();
        var ack = await peer.Receive();

        await Assert.That(ack[6]).IsEqualTo((byte)128);
        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);
    }

    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task GapOnAnotherChannel_UnblocksBufferedSequence(int filledId)
    {
        var config = new ConnectionConfig { Channels = [QosType.ReliableSequenced, QosType.Reliable] };
        var listener = new Listener();
        var server = new UNetServer(config, listener);
        var client = new UNetClient(server, new IPEndPoint(IPAddress.Loopback, 1), 1, 1, 1, 1);

        client.ProcessDataPacket(new byte[] { 0, 0, 7, 1, 1, 1, 42 });

        await Assert.That(listener.Deliveries).IsEqualTo(0);

        client.ProcessDataPacket(new byte[] { 1, 0, 6, 0, (byte)filledId, 11 });

        await Assert.That(listener.Payloads.SequenceEqual(new byte[] { 11, 42 })).IsTrue();
    }

    [Test]
    public async Task SingleUnrelatedGap_DoesNotBlockSequencedChannel()
    {
        var config = new ConnectionConfig { Channels = [QosType.ReliableSequenced, QosType.Reliable] };
        var listener = new Listener();
        var server = new UNetServer(config, listener);
        var client = new UNetClient(server, new IPEndPoint(IPAddress.Loopback, 1), 1, 1, 1, 1);

        for (int id = 2; id <= 256; id++)
        {
            client.ProcessDataPacket(new byte[] { 1, 0, 6, (byte)(id >> 8), (byte)id, 11 });
        }

        client.ProcessDataPacket(new byte[] { 0, 0, 7, 1, 1, 1, 42 });

        await Assert.That(listener.Deliveries).IsEqualTo(256);
        await Assert.That(listener.Payloads[^1]).IsEqualTo((byte)42);
    }

    [Test]
    public async Task DisconnectInCallback_StopsBufferedAndPackedDeliveries()
    {
        var listener = new Listener();
        var server = new UNetServer(
            new ConnectionConfig { Channels = [QosType.ReliableSequenced] },
            listener);
        var client = new UNetClient(server, new IPEndPoint(IPAddress.Loopback, 1), 1, 1, 1, 1);

        listener.Reply = () =>
        {
            client.Disconnect();
            throw new InvalidOperationException();
        };

        client.ProcessDataPacket(new byte[] { 0, 0, 7, 0, 2, 2, 2 });
        client.ProcessDataPacket(new byte[] { 0, 0, 7, 0, 1, 1, 1, 0, 0, 7, 0, 3, 3, 3 });

        await Assert.That(listener.Payloads.SequenceEqual(new byte[] { 1 })).IsTrue();
    }
}
