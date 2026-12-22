namespace UNetLib.HLAPI.Messages;

public class AddPlayerMessage : IMessageBase
{
    public short PlayerControllerId { get; set; }
    public int MsgSize { get; set; }
    public byte[]? MsgData { get; set; } = [];

    public void Deserialize(NetworkReader reader)
    {
        PlayerControllerId = (short) reader.ReadUInt16();
        MsgData = reader.ReadBytesAndSize();
        MsgSize = MsgData?.Length ?? 0;
    }

    public void Serialize(NetworkWriter writer)
    {
        writer.Write((ushort) PlayerControllerId);
        writer.WriteBytesAndSize(MsgData, MsgSize);
    }

    public override string ToString()
    {
        return $"AddPlayerMessage(PlayerControllerId={PlayerControllerId}, MsgSize={MsgSize})";
    }
}
