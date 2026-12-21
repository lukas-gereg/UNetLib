using UNetLib.LLAPI;

namespace UNetLib.Tests;

public class UnreliableSequencedTests
{
    [Test]
    public async Task SendingAndReceiving_UseIndependentSequences()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced, QosType.Reliable);
        var client = peer.CreateClient();

        for (byte sequence = 1; sequence <= 3; sequence++)
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 5, sequence, sequence });
            client.SendByChannel([42], 0);
            var packet = await peer.Receive();

            await Assert.That(packet.AsSpan(12).SequenceEqual(
                new byte[] { 0, 0, 5, sequence, 42 })).IsTrue();
        }

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
    }

    [Test]
    public async Task PackedMessages_RejectDuplicatesAndLatePacketsAcrossWrap()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced);
        var client = peer.CreateClient();

        // Skip 255 on the first wrap, then duplicate it on the next.
        // 129 is ambiguous after 1, but advances by 127 after 2.
        byte[] sequences = [254, 0, 254, 255, 0, 1, 129, 2, 129, 255, 255, 0, 254];
        var packet = sequences.SelectMany(id => new byte[] { 0, 0, 5, id, id }).ToArray();

        client.ProcessDataPacket(packet);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(
            new byte[] { 254, 0, 1, 2, 129, 255, 0 })).IsTrue();
    }

    [Test]
    public async Task OutgoingSequence_StartsAtOneAndWrapsThroughZero()
    {
        using var peer = new Loopback(QosType.UnreliableSequenced);
        var client = peer.CreateClient();

        for (int id = 1; id <= 257; id++)
        {
            client.SendByChannel([42], 0);
            var packet = await peer.Receive();

            await Assert.That(packet.AsSpan(6).SequenceEqual(
                new byte[] { 0, 0, 5, (byte)id, 42 })).IsTrue();
        }
    }
}
