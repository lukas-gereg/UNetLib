namespace UNetLib.HLAPI.Messages;

public interface IMessageBase
{
    public void Deserialize(NetworkReader reader);

    /// <summary>Write the message synchronously. The transport may reuse the writer after this call.</summary>
    public void Serialize(NetworkWriter writer);
}