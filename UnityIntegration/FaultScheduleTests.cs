namespace UNetLib.Unity.Tests;

public class FaultScheduleTests
{
    [Test]
    public async Task Schedule_DropsFirstPacketAndPrioritizesLossOverDelay()
    {
        await Assert.That(FaultSchedule.ForPacket(1)).IsEqualTo(Fault.Drop);
        await Assert.That(FaultSchedule.ForPacket(2)).IsEqualTo(Fault.None);
        await Assert.That(FaultSchedule.ForPacket(18)).IsEqualTo(Fault.Drop);

        await Assert.That(FaultSchedule.ForPacket(23)).IsEqualTo(Fault.Delay);
        await Assert.That(FaultSchedule.ForPacket(31)).IsEqualTo(Fault.Duplicate);

        // Packet 69 is both the fifth scheduled drop and the third scheduled delay.
        await Assert.That(FaultSchedule.ForPacket(69)).IsEqualTo(Fault.Drop);
    }
}
