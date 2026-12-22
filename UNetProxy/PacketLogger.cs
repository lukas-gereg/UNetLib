using System.Net;
using Spectre.Console;
using UNetLib.HLAPI;
using UNetLib.HLAPI.Messages;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using UNetLib.LLAPI.Utils;

namespace UNetProxy;

internal sealed class PacketLogger(IAnsiConsole console, ConnectionConfig config, ProxySettings settings)
{
    public void Write(byte[] buffer, IPEndPoint from, IPEndPoint to, bool fromClient)
    {
        string direction;
        if (fromClient)
        {
            direction = "[[CLIENT -> SERVER]]";
        }
        else
        {
            direction = "[[SERVER -> CLIENT]]";
        }

        var route = $"[[{DateTime.Now:HH:mm:ss}]] {direction} From {from} To {to} ({buffer.Length} bytes)";

        var reader = new LLNetworkReader(buffer);
        var connectionId = reader.ReadUInt16();

        if (connectionId == 0)
        {
            WriteSystemPacket(reader, route);
            return;
        }

        var header = ReadDataHeader(reader, connectionId);

        if (reader.IsAtEnd)
        {
            if (settings.LogAcks)
            {
                console.MarkupLine($"[green]{route} (Acknowledge Packet)[/]\n{header}");
            }

            return;
        }

        console.MarkupLine($"[green]{route} (User Packet)[/]\n{header}");

        while (!reader.IsAtEnd)
        {
            WriteFrame(reader);
        }
    }

    private string ReadDataHeader(LLNetworkReader reader, ushort connectionId)
    {
        var header = $"ConnectionId={connectionId}, PacketId={reader.ReadUInt16()}, SessionId={reader.ReadUInt16()}";

        if (config.Channels.Exists(ChannelUtils.IsChannelReliable))
        {
            header += $", AckMessageId={reader.ReadUInt16()}, Acks={reader.ReadUInt32()}";

            if (config.IsAcksLong)
            {
                header += $", {reader.ReadUInt32()}";
            }
        }

        return header;
    }

    private void WriteFrame(LLNetworkReader reader)
    {
        var start = reader.Position;
        var channel = reader.ReadByte();
        var size = reader.ReadUInt16();
        var combined = (size & TransportFrame.CombinedFlag) != 0;
        var end = start + (size & TransportFrame.MaxLength);

        if (end < reader.Position || end > reader.Length)
        {
            throw new InvalidDataException("Invalid transport frame length.");
        }

        if (channel >= config.Channels.Count)
        {
            console.WriteLine($"Invalid ChannelId={channel}");
            reader.Position = end;
            return;
        }

        var qos = config.GetChannelType(channel);

        if (combined && qos != QosType.Reliable)
        {
            throw new InvalidDataException("Unexpected combined message.");
        }

        var info = ReadFrameHeader(reader, channel, qos, end, out var partial);

        if (partial)
        {
            // A fragment need not begin or end on an HLAPI message boundary.
            console.WriteLine($"{info}, PayloadBytes={end - reader.Position}");
            reader.Position = end;
            return;
        }

        console.WriteLine(info);

        var bytes = reader.ReadBytes((int) (end - reader.Position));

        if (combined)
        {
            WriteCombinedPayload(bytes);
        }
        else
        {
            WritePayload(bytes);
        }
    }

    private static string ReadFrameHeader(
        LLNetworkReader reader,
        byte channel,
        QosType qos,
        long end,
        out bool partial)
    {
        var reliable = ChannelUtils.IsChannelReliable(qos);
        var sequenced = ChannelUtils.IsChannelSequenced(qos);
        var fragmented = qos is QosType.ReliableFragmented or QosType.UnreliableFragmented;
        var headerSize = TransportFrame.HeaderSize(reliable, sequenced, fragmented);
        var extra = headerSize - TransportFrame.BaseHeaderSize;

        if (end - reader.Position < extra)
        {
            throw new InvalidDataException("Truncated transport frame header.");
        }

        var info = $"ChannelId={channel}/{qos}";

        if (reliable)
        {
            info += $", MessageId={reader.ReadUInt16()}";
        }

        if (sequenced)
        {
            info += $", OrderedMessageId={reader.ReadByte()}";
        }

        partial = false;

        if (!fragmented)
        {
            return info;
        }

        var group = reader.ReadByte();
        var index = reader.ReadByte();
        var count = reader.ReadByte();
        partial = count != 1 || index != 0;

        return $"{info}, Group={group}, FragmentIndex={index}, FragmentCount={count}";
    }

    private void WriteCombinedPayload(ReadOnlySpan<byte> remaining)
    {
        do
        {
            var part = TransportFrame.ReadCombinedPart(ref remaining);
            WritePayload(part.ToArray());
        } while (!remaining.IsEmpty);
    }

    private void WritePayload(byte[] bytes)
    {
        var payload = new NetworkReader(bytes);

        while (payload.Length - payload.Position >= 4)
        {
            var size = payload.ReadUInt16();
            var type = payload.ReadInt16();

            if (size > payload.Length - payload.Position)
            {
                break;
            }

            try
            {
                WriteMessage(type, payload.ReadBytes(size));
            }
            catch (Exception ex) when (
                ex is EndOfStreamException or IndexOutOfRangeException or OverflowException)
            {
                console.WriteLine($"  Invalid HLAPI message {type} ({size} bytes)");
            }
        }
    }

    private void WriteMessage(short type, byte[] bytes)
    {
        var reader = new NetworkReader(bytes);

        if (type is MsgType.Command or MsgType.UpdateVars)
        {
            string prefix;
            string name;
            if (type == MsgType.Command)
            {
                prefix = $"Server Command: CmdHash={(int) reader.ReadPackedUInt32()}, ";
                name = "CmdBuffer";
            }
            else
            {
                prefix = "UpdateVars: ";
                name = "VarBuffer";
            }

            var netId = reader.ReadNetworkId();
            var data = "";
            if (reader.Position < reader.Length)
            {
                data = BitConverter.ToString(bytes, (int)reader.Position);
            }

            console.WriteLine($"  {prefix}NetId={netId}, {name}={data}");
            return;
        }

        IMessageBase? message = type switch
        {
            MsgType.ObjectDestroy or MsgType.ObjectHide => new ObjectDestroyMessage(),
            MsgType.ObjectSpawn => new ObjectSpawnMessage(),
            MsgType.Owner => new OwnerMessage(),
            MsgType.ObjectSpawnScene => new ObjectSpawnSceneMessage(),
            MsgType.SpawnFinished => new ObjectSpawnFinishedMessage(),

            MsgType.CRC => new CrcMessage(),
            MsgType.Error => new ErrorMessage(),

            MsgType.Ready => new ReadyMessage(),
            MsgType.NotReady => new NotReadyMessage(),
            MsgType.AddPlayer => new AddPlayerMessage(),
            MsgType.RemovePlayer => new RemovePlayerMessage(),
            MsgType.Scene => new StringMessage(),

            MsgType.LobbyReadyToBegin => new LobbyReadyToBeginMessage(),
            MsgType.LobbySceneLoaded => new IntegerMessage(),
            MsgType.LobbyAddPlayerFailed => new EmptyMessage(),
            _ => null
        };

        if (message == null)
        {
            console.WriteLine($"  HLAPI Message: Size={bytes.Length}, MsgType={type}, MsgBuffer={BitConverter.ToString(bytes)}");
            return;
        }

        message.Deserialize(reader);
        console.WriteLine($"  HLAPI Message: {message}");
    }

    private void WriteSystemPacket(LLNetworkReader reader, string route)
    {
        var type = reader.ReadEnum<SystemPacket.SystemRequestType>();

        if (type == SystemPacket.SystemRequestType.Ping && !settings.LogPings)
        {
            return;
        }

        SystemPacket? packet = type switch
        {
            SystemPacket.SystemRequestType.ConnectRequest => new ConnectPacket(),
            SystemPacket.SystemRequestType.Disconnect => new DisconnectPacket(),
            SystemPacket.SystemRequestType.Ping => new PingPacket(),
            _ => null
        };

        if (packet == null)
        {
            console.MarkupLine($"[red]{route} (Unknown System Packet: {type})[/]");
            return;
        }

        reader.Position = 0;
        packet.Deserialize(reader);
        console.MarkupLine($"[blue]{route} ({type})[/]\n{packet}");
    }
}
