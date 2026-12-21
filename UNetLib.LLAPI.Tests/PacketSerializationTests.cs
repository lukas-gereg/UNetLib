using UNetLib.LLAPI.Packet;

namespace UNetLib.LLAPI.Tests;

public class PacketSerializationTests
{
    [Test]
    public async Task ConnectPacket_Serialization_IsSymmetrical()
    {
        var expected = new ConnectPacket
        {
            ConnectionId = 42,
            RequestType = SystemPacket.SystemRequestType.ConnectRequest,
            PacketId = 1,
            SessionId = 100,

            LocalConnectionId = 200,
            RemoteConnectionId = 300,

            LibVersion = 123456,
            Crc = 654321
        };

        var actual = RoundTrip(expected);

        using var _ = Assert.Multiple();
        await AssertHeader(expected, actual);

        await Assert.That(actual.LocalConnectionId).IsEqualTo(expected.LocalConnectionId);
        await Assert.That(actual.RemoteConnectionId).IsEqualTo(expected.RemoteConnectionId);
        await Assert.That(actual.LibVersion).IsEqualTo(expected.LibVersion);
        await Assert.That(actual.Crc).IsEqualTo(expected.Crc);
    }

    [Test]
    public async Task DisconnectPacket_Serialization_IsSymmetrical()
    {
        var expected = new DisconnectPacket
        {
            ConnectionId = 42,
            RequestType = SystemPacket.SystemRequestType.Disconnect,
            PacketId = 1,
            SessionId = 100,

            LibVersion = 123456,
            Reason = DisconnectPacket.DisconnectReason.Timeout
        };

        var actual = RoundTrip(expected);

        using var _ = Assert.Multiple();
        await AssertHeader(expected, actual);

        await Assert.That(actual.LibVersion).IsEqualTo(expected.LibVersion);
        await Assert.That(actual.Reason).IsEqualTo(expected.Reason);
    }

    [Test]
    public async Task PingPacket_Serialization_IsSymmetrical()
    {
        var expected = new PingPacket
        {
            ConnectionId = 42,
            RequestType = SystemPacket.SystemRequestType.Ping,
            PacketId = 1,
            SessionId = 100,

            SentPingTime = 1111,
            AckPingTime = 2222,
            LocalTimeCorrection = 3333,

            IntDropRate = 10,
            ExtDropRate = 20,

            RemoteSessionId = 300
        };

        var actual = RoundTrip(expected);

        using var _ = Assert.Multiple();
        await AssertHeader(expected, actual);

        await Assert.That(actual.SentPingTime).IsEqualTo(expected.SentPingTime);
        await Assert.That(actual.AckPingTime).IsEqualTo(expected.AckPingTime);
        await Assert.That(actual.LocalTimeCorrection).IsEqualTo(expected.LocalTimeCorrection);

        await Assert.That(actual.IntDropRate).IsEqualTo(expected.IntDropRate);
        await Assert.That(actual.ExtDropRate).IsEqualTo(expected.ExtDropRate);

        await Assert.That(actual.RemoteSessionId).IsEqualTo(expected.RemoteSessionId);
    }

    private static TPacket RoundTrip<TPacket>(TPacket packet) where TPacket : SystemPacket, new()
    {
        var writer = new LLNetworkWriter();
        packet.Serialize(writer);

        var result = new TPacket();
        result.Deserialize(new LLNetworkReader(writer.ToArray()));

        return result;
    }

    private static async Task AssertHeader(SystemPacket expected, SystemPacket actual)
    {
        await Assert.That(actual.ConnectionId).IsEqualTo(expected.ConnectionId);
        await Assert.That(actual.RequestType).IsEqualTo(expected.RequestType);
        await Assert.That(actual.PacketId).IsEqualTo(expected.PacketId);
        await Assert.That(actual.SessionId).IsEqualTo(expected.SessionId);
    }
}
