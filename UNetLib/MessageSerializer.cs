using UNetLib.HLAPI;
using UNetLib.HLAPI.Messages;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib;

// Each thread caches one idle writer of each kind. Take it out of the cache
// while serializing so a nested send cannot overwrite the outer message.
internal static class MessageSerializer
{
    [ThreadStatic] private static NetworkWriter? _messageWriter;
    [ThreadStatic] private static LLNetworkWriter? _packetWriter;

    public static byte[] Serialize(IMessageBase message)
    {
        var writer = _messageWriter ?? new NetworkWriter();
        _messageWriter = null;

        try
        {
            message.Serialize(writer);
            return writer.ToArray();
        }
        finally
        {
            writer.Reset();
            _messageWriter = writer;
        }
    }

    public static byte[] Serialize(SystemPacket packet)
    {
        var writer = _packetWriter ?? new LLNetworkWriter();
        _packetWriter = null;

        try
        {
            packet.Serialize(writer);
            return writer.ToArray();
        }
        finally
        {
            writer.Reset();
            _packetWriter = writer;
        }
    }
}
