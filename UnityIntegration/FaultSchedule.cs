namespace UNetLib.Unity.Tests;

internal enum Fault
{
    None,
    Drop,
    Delay,
    Duplicate
}

internal static class FaultSchedule
{
    public static Fault ForPacket(int number)
    {
        if (number % 17 == 1)
        {
            return Fault.Drop;
        }

        if (number % 23 == 0)
        {
            return Fault.Delay;
        }

        if (number % 31 == 0)
        {
            return Fault.Duplicate;
        }

        return Fault.None;
    }
}
