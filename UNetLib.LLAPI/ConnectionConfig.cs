namespace UNetLib.LLAPI;

public class ConnectionConfig
{
    /// <summary>Maximum outgoing data datagram in bytes, including headers. Match Unity's PacketSize.</summary>
    public ushort PacketSize { get; set; } = 1500;
    public ushort FragmentSize { get; set; } = 500;

    /// <summary>Milliseconds without a new ping, data packet or ACK before disconnecting.</summary>
    public uint DisconnectTimeout { get; set; } = 2000;

    /// <summary>Milliseconds to wait before resending an unacknowledged reliable message.</summary>
    public uint ResendTimeout { get; set; } = 500;

    /// <summary>Maximum frames buffered per client outside the 32-ID send window.</summary>
    public int MaxQueuedMessages { get; set; } = 4096;

    /// <summary>Maximum payload bytes buffered per client, including partially sent frames.</summary>
    public int MaxQueuedBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>Maximum out-of-order messages and incomplete fragments held per peer.</summary>
    public int MaxBufferedReceiveMessages { get; set; } = 4096;

    /// <summary>Maximum payload bytes retained for ordering and fragment assembly per peer.</summary>
    public int MaxBufferedReceiveBytes { get; set; } = 16 * 1024 * 1024;
    public bool IsAcksLong { get; set; }
    public List<QosType> Channels { get; set; } = [];

    public QosType GetChannelType(byte channelId)
    {
        if (channelId >= Channels.Count)
        {
            return QosType.Unreliable;
        }

        return Channels[channelId];
    }
}
