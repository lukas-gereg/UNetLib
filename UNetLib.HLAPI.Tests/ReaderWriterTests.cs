using System.Drawing;
using System.Numerics;
using UNetLib.HLAPI.Messages;

namespace UNetLib.HLAPI.Tests;

public class ReaderWriterTests
{
    [Test]
    public async Task SizedSlice_DoesNotWriteUnusedBufferOrCorruptNextField()
    {
        var writer = new NetworkWriter();
        writer.WriteBytesAndSize([1, 2, 99], 2);
        writer.Write("🎮");

        await Assert.That(() => writer.WriteBytesAndSize([1], 2)).Throws<ArgumentOutOfRangeException>();

        await Assert.That(() => writer.WriteBytesFull(new byte[65536]))
            .Throws<ArgumentOutOfRangeException>();

        var reader = new NetworkReader(writer.ToArray());

        await Assert.That(reader.ReadBytesAndSize()!.SequenceEqual(new byte[] { 1, 2 })).IsTrue();
        await Assert.That(reader.ReadString()).IsEqualTo("🎮");
        await Assert.That(reader.Position).IsEqualTo(reader.Length);
    }

    [Test]
    public async Task PackedIntegers_MatchWireBytesAtWidthChanges()
    {
        (ulong Value, string Bytes)[] samples =
        [
            (240, "F0"), (241, "F101"), (2287, "F8FF"), (2288, "F90000"),
            (67823, "F9FFFF"), (67824, "FAF00801"), (1UL << 24, "FB00000001"),
            (1UL << 32, "FC0000000001"), (1UL << 40, "FD000000000001"),
            (1UL << 48, "FE00000000000001"), (ulong.MaxValue, "FFFFFFFFFFFFFFFFFF")
        ];

        foreach (var (value, bytes) in samples)
        {
            var writer = new NetworkWriter();
            writer.WritePackedUInt64(value);

            var actual = writer.ToArray();

            await Assert.That(Convert.ToHexString(actual)).IsEqualTo(bytes);
            await Assert.That(new NetworkReader(actual).ReadPackedUInt64()).IsEqualTo(value);
        }
    }

    [Test]
    public async Task ReusedMessages_ClearOptionalAndRepeatedFields()
    {
        var crc = new CrcMessage();
        crc.AddScript("old", 0);
        crc.Deserialize(new NetworkReader([0, 0]));

        await Assert.That(crc.Scripts.Count).IsEqualTo(0);

        var spawn = new ObjectSpawnMessage { Rotation = Quaternion.Identity };
        spawn.Deserialize(new NetworkReader(new byte[31]));

        await Assert.That(spawn.Rotation).IsNull();

        var scene = new ObjectSpawnSceneMessage();
        scene.Deserialize(new NetworkReader(new byte[16]));

        await Assert.That(scene.Payload.Length).IsEqualTo(0);
    }

    [Test]
    public async Task Char_UsesOneByteLikeUnityAndPreservesNextField()
    {
        var writer = new NetworkWriter();

        writer.Write('\u00e9');
        writer.Write('\u016a');
        writer.Write((byte)0xab);

        // Unity 5.5 casts each char to a byte, including values above 255.
        byte[] wire = [0xe9, 0x6a, 0xab];

        await Assert.That(writer.ToArray().SequenceEqual(wire)).IsTrue();

        var reader = new NetworkReader(wire);

        await Assert.That(reader.ReadChar()).IsEqualTo('\u00e9');
        await Assert.That(reader.ReadChar()).IsEqualTo('j');
        await Assert.That(reader.ReadByte()).IsEqualTo((byte)0xab);
    }

    [Test]
    public async Task ReadWrite_Byte_IsSymmetrical()
    {
        const byte expected = 123;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadByte()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_SByte_IsSymmetrical()
    {
        const sbyte expected = -100;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadSByte()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Boolean_IsSymmetrical()
    {
        const bool expected = true;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadBoolean()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_ByteArray_IsSymmetrical()
    {
        var expected = new byte[] { 1, 2, 3, 4, 5 };
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadBytes(expected.Length)).IsEquivalentTo(expected);
    }

    [Test]
    public async Task ReadWrite_Int16_IsSymmetrical()
    {
        const short expected = 12345;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadInt16()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_UInt16_IsSymmetrical()
    {
        const ushort expected = 12345;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadUInt16()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Int32_IsSymmetrical()
    {
        const int expected = 123456789;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadInt32()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_UInt32_IsSymmetrical()
    {
        const uint expected = 123456789;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadUInt32()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Int64_IsSymmetrical()
    {
        const long expected = 1234567890123456789;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadInt64()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_UInt64_IsSymmetrical()
    {
        const ulong expected = 12345678901234567890;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadUInt64()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Float_IsSymmetrical()
    {
        const float expected = 123.456f;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadSingle()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Double_IsSymmetrical()
    {
        const double expected = 123.456789;
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadDouble()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_PackedUInt32_IsSymmetrical()
    {
        const uint expected = 300;
        var reader = ReadBack(writer => writer.WritePackedUInt32(expected));

        await Assert.That(reader.ReadPackedUInt32()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_PackedUInt64_IsSymmetrical()
    {
        const ulong expected = 70000;
        var reader = ReadBack(writer => writer.WritePackedUInt64(expected));

        await Assert.That(reader.ReadPackedUInt64()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_String_IsSymmetrical()
    {
        const string expected = "Hello, World!";
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadString()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Vector2_IsSymmetrical()
    {
        var expected = new Vector2(1.0f, 2.0f);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadVector2()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Vector3_IsSymmetrical()
    {
        var expected = new Vector3(1.0f, 2.0f, 3.0f);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadVector3()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Vector4_IsSymmetrical()
    {
        var expected = new Vector4(1.0f, 2.0f, 3.0f, 4.0f);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadVector4()).IsEqualTo(expected);
    }

    [Test]
    public async Task Color_MatchesUnityNormalizedFloats()
    {
        var writer = new NetworkWriter();
        var color = Color.FromArgb(255, 255, 128, 0);
        writer.Write(color);

        // Unity 5.5 NetworkWriter.Write((Color)new Color32(255, 128, 0, 255)).
        var wire = Convert.FromHexString("0000803F8180003F000000000000803F");

        await Assert.That(writer.ToArray().SequenceEqual(wire)).IsTrue();
        await Assert.That(new NetworkReader(wire).ReadColor()).IsEqualTo(color);

        var floats = new NetworkWriter();
        floats.Write(new Vector4(-1f, 0.5f, 2f, 0.25f));

        // Unity 5.5 casts each clamped component to a byte, truncating fractions.
        await Assert.That(new NetworkReader(floats.ToArray()).ReadColor())
            .IsEqualTo(Color.FromArgb(63, 0, 127, 255));
    }

    [Test]
    public async Task ReadWrite_Color32_IsSymmetrical()
    {
        var expected = Color.FromArgb(255, 100, 150, 200);
        var reader = ReadBack(writer => writer.Write(expected, asByte: true));

        await Assert.That(reader.ReadColor32()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Quaternion_IsSymmetrical()
    {
        var expected = new Quaternion(1.0f, 2.0f, 3.0f, 4.0f);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadQuaternion()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_Matrix4x4_IsSymmetrical()
    {
        var expected = new Matrix4x4(
            1.0f, 2.0f, 3.0f, 4.0f,
            5.0f, 6.0f, 7.0f, 8.0f,
            9.0f, 10.0f, 11.0f, 12.0f,
            13.0f, 14.0f, 15.0f, 16.0f);

        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadMatrix4x4()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_NetworkInstanceId_IsSymmetrical()
    {
        var expected = new NetworkInstanceId(123456);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadNetworkId()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_NetworkSceneId_IsSymmetrical()
    {
        var expected = new NetworkSceneId(654321);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadSceneId()).IsEqualTo(expected);
    }

    [Test]
    public async Task ReadWrite_NetworkHash128_IsSymmetrical()
    {
        var guid = Guid.NewGuid();
        var expected = NetworkHash128.Parse(guid);
        var reader = ReadBack(writer => writer.Write(expected));

        await Assert.That(reader.ReadNetworkHash128()).IsEqualTo(expected);
    }

    private static NetworkReader ReadBack(Action<NetworkWriter> write)
    {
        var writer = new NetworkWriter();
        write(writer);

        return new NetworkReader(writer.ToArray());
    }
}
