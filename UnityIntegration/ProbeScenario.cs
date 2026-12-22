using UNetLib.LLAPI;

namespace UNetLib.Unity.Tests;

internal enum NetworkCondition
{
    Clean,
    ScheduledFaults,
    DropFinalMessage,
    DropResponses,
    DropHandshake
}

internal sealed record ProbeScenario(
    QosType Channel,
    int MessageCount,
    NetworkCondition Condition = NetworkCondition.Clean,
    int BurstSize = 1)
{
    public bool Fragmented
    {
        get { return Channel == QosType.ReliableFragmented; }
    }

    public bool QueuePressure
    {
        get { return Fragmented && Condition == NetworkCondition.Clean; }
    }

    public bool ExpectCombined
    {
        get { return Channel == QosType.Reliable; }
    }

    public ConnectionConfig CreateConfig()
    {
        var config = new ConnectionConfig { Channels = [Channel] };

        if (Fragmented && !QueuePressure)
        {
            config.FragmentSize = 4;
        }

        return config;
    }
}
