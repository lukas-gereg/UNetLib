namespace UNetLib.LLAPI;

public class ConnectionConfig
{
    public ushort FragmentSize { get; set; } = 500;
    public uint DisconnectTimeout { get; set; } = 2000;

    /// <summary>Milliseconds to wait before resending an unacknowledged reliable message.</summary>
    public uint ResendTimeout { get; set; } = 500;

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