using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Tests;

public class ConcurrentSendTests
{
    [Test]
    public async Task SystemPackets_ReuseWriterWithoutChangingEarlierBytes()
    {
        var packet = new TrackedDisconnect();
        var first = MessageSerializer.Serialize(packet);
        var writer = packet.Writer;

        packet.Reason = DisconnectPacket.DisconnectReason.Timeout;
        var second = MessageSerializer.Serialize(packet);

        await Assert.That(ReferenceEquals(writer, packet.Writer)).IsTrue();
        await Assert.That(second.Length).IsEqualTo(first.Length);
        await Assert.That(first[^1]).IsEqualTo((byte)DisconnectPacket.DisconnectReason.Ok);
        await Assert.That(second[^1]).IsEqualTo((byte)DisconnectPacket.DisconnectReason.Timeout);
    }

    private sealed class TrackedDisconnect : DisconnectPacket
    {
        public LLNetworkWriter? Writer { get; private set; }

        public override void Serialize(LLNetworkWriter writer)
        {
            Writer = writer;
            base.Serialize(writer);
        }
    }
}
