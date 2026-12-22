using System.Buffers.Binary;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Tests;

// Encode test traffic independently of the server's outbound packet builder.
// Frame bytes stay visible at the call site for tests of the wire format.
internal static class TestPackets
{
    public static byte[] ReliablePacket(
        ushort packetId,
        byte[]? frames = null,
        ushort ack = 0,
        uint mask = uint.MaxValue,
        ushort session = 111,
        ushort connection = 1)
    {
        var data = new byte[12 + (frames?.Length ?? 0)];

        BinaryPrimitives.WriteUInt16BigEndian(data, connection);
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(2), packetId);
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(4), session);

        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(6), ack);
        BinaryPrimitives.WriteUInt32BigEndian(data.AsSpan(8), mask);

        frames?.CopyTo(data, 12);

        return data;
    }

    public static byte[] Request(ushort session)
    {
        return Serialize(new ConnectPacket
        {
            RequestType = SystemPacket.SystemRequestType.ConnectRequest,
            LocalConnectionId = 1,
            SessionId = session
        });
    }

    public static byte[] Serialize(SystemPacket packet)
    {
        var writer = new LLNetworkWriter();
        packet.Serialize(writer);

        return writer.ToArray();
    }

    public static byte[] ReplyToPing(byte[] data, ushort session, ushort packetId = 0)
    {
        var ping = new PingPacket();
        ping.Deserialize(new LLNetworkReader(data));

        return Serialize(new PingPacket
        {
            RequestType = SystemPacket.SystemRequestType.Ping,
            PacketId = packetId,
            SessionId = session,
            RemoteSessionId = BinaryPrimitives.ReverseEndianness(ping.SessionId),
            LocalConnectionId = ping.RemoteConnectionId,
            RemoteConnectionId = ping.LocalConnectionId
        });
    }
}
