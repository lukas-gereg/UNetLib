using UNetLib.LLAPI;

namespace UNetLib;

// Keep an active writer out of the thread cache until the entire send completes.
internal readonly ref struct PacketLease
{
    [ThreadStatic] private static LLNetworkWriter? _packetWriter;

    public LLNetworkWriter Writer { get; }

    public PacketLease()
    {
        Writer = _packetWriter ?? new LLNetworkWriter();
        _packetWriter = null;
    }

    public void Dispose()
    {
        Writer.Reset();
        _packetWriter = Writer;
    }
}
