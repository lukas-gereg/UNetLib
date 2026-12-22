using UNetLib.LLAPI.Packet;

namespace UNetLib.LLAPI.Tests;

public class ReaderWriterTests
{
    [Test]
    public async Task ReadWrite_Byte_IsSymmetrical()
    {
        const byte expected = 123;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadByte()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_ByteArray_IsSymmetrical()
    {
        var expected = new byte[] { 1, 2, 3, 4, 5 };
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadBytes(expected.Length)).IsEquivalentTo(expected);
    }

    [Test]
    public async Task ReadEnum_RequiresByteBackedEnum()
    {
        var writer = new LLNetworkWriter();
        writer.Write(QosType.ReliableSequenced);
        writer.Write(SystemPacket.SystemRequestType.Ping);
        var buffer = writer.ToArray();

        await Assert.That(buffer.SequenceEqual(new byte[] { 5, 4 })).IsTrue();

        // The original reader unboxes a byte directly. QosType is backed by int.
        await Assert.That(() => new LLNetworkReader(buffer).ReadEnum<QosType>())
            .Throws<InvalidCastException>();

        var reader = new LLNetworkReader(buffer);
        await Assert.That((QosType)reader.ReadByte()).IsEqualTo(QosType.ReliableSequenced);
        await Assert.That(reader.ReadEnum<SystemPacket.SystemRequestType>())
            .IsEqualTo(SystemPacket.SystemRequestType.Ping);
        await Assert.That(reader.IsAtEnd).IsTrue();
    }

    [Test]
    public async Task ReadWrite_UInt16_IsSymmetrical()
    {
        const ushort expected = 54321;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadUInt16()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_UInt32_IsSymmetrical()
    {
        const uint expected = 1234567890;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadUInt32()).IsEqualTo(expected);
    }

    private static LLNetworkReader ReadBack(Action<LLNetworkWriter> write)
    {
        var writer = new LLNetworkWriter();
        write(writer);

        return new LLNetworkReader(writer.ToArray());
    }
}
