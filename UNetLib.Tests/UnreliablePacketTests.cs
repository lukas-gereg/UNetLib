using UNetLib.LLAPI;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class UnreliablePacketTests
{
    [Test]
    public async Task UnreliableSequenced_ResumesAfterLargeGapAcrossPacketIdWrap()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced);
        await peer.ConnectAsync(pingId: 0xff7f);

        peer.Server.HandleIncomingPacket([0, 1, 255, 128, 0, 111, 0, 0, 5, 1, 11], peer.Endpoint);

        // Lose 127 datagrams, then receive two messages together and a duplicate datagram.
        byte[] packed = [0, 1, 0, 0, 0, 111, 0, 0, 5, 129, 22, 0, 0, 5, 130, 33];
        peer.Server.HandleIncomingPacket(packed, peer.Endpoint);
        peer.Server.HandleIncomingPacket(packed, peer.Endpoint);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 11, 22, 33 })).IsTrue();
    }

    [Test]
    public async Task IdleSequencedChannel_ResumesAfterOtherTrafficWrapsPacketId()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced, QosType.Unreliable);
        await peer.ConnectAsync();

        peer.Server.HandleIncomingPacket([0, 1, 0, 1, 0, 111, 0, 0, 5, 1, 11], peer.Endpoint);

        foreach (byte high in new byte[] { 96, 192, 255 })
        {
            peer.Server.HandleIncomingPacket([0, 1, high, 0, 0, 111, 1, 0, 4, 42], peer.Endpoint);
        }

        peer.Server.HandleIncomingPacket([0, 1, 0, 1, 0, 111, 0, 0, 5, 2, 22], peer.Endpoint);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(
            new byte[] { 11, 42, 42, 42, 22 })).IsTrue();
    }

    [Test]
    public async Task LateDatagram_DoesNotRewindUnreliableSequenceOrSuppressReliableMessage()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced, QosType.Reliable);
        await peer.ConnectAsync();

        void Receive(byte id, params byte[] extra)
        {
            peer.Server.HandleIncomingPacket(
                ReliablePacket(id, [0, 0, 5, id, id, .. extra]), peer.Endpoint);
        }

        Receive(131);
        Receive(1, 1, 0, 6, 0, 1, 42);
        Receive(132);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 131, 42, 132 })).IsTrue();
    }

    [Test]
    public async Task UnreliableOnly_PackedUnityMessagesHaveNoAckFields()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced);
        await peer.ConnectAsync();

        peer.Server.HandleIncomingPacket([0, 1, 0, 1, 0, 111, 0, 0, 5, 1, 42, 0, 0, 5, 2, 43], peer.Endpoint);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 42, 43 })).IsTrue();
        await Assert.That(peer.Available).IsEqualTo(0);
    }
}
