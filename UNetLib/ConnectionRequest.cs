using System.Net;
using UNetLib.LLAPI.Packet;

namespace UNetLib;

/// <summary>
/// Represents a pending connection request from a remote endpoint.
/// </summary>
public class ConnectionRequest
{
    private readonly UNetServer _server;

    internal ConnectPacket Packet { get; }

    private HashSet<(ushort Session, ushort Connection)>? _superseded;

    /// <summary>
    /// The remote endpoint of the client requesting the connection.
    /// </summary>
    public IPEndPoint RemoteEndPoint { get; }

    internal ConnectionRequest(
        UNetServer server,
        ConnectPacket connectPacket,
        IPEndPoint remoteEndPoint)
    {
        _server = server;
        Packet = connectPacket;
        RemoteEndPoint = remoteEndPoint;
    }

    // Session IDs are random. While a decision is pending, a retry of any
    // previously seen session cannot supersede the current one.
    internal ConnectionRequest? Supersede(ConnectPacket incoming)
    {
        var current = (Packet.SessionId, Packet.LocalConnectionId);
        var next = (incoming.SessionId, incoming.LocalConnectionId);

        if (next == current || _superseded?.Contains(next) == true)
        {
            return null;
        }

        var history = _superseded ?? new();
        history.Add(current);
        _superseded = null;

        return new ConnectionRequest(_server, incoming, RemoteEndPoint) { _superseded = history };
    }

    /// <summary>
    /// Accepts the connection request and proceeds with the handshake.
    /// </summary>
    public void Accept()
    {
        _server.AcceptConnection(this);
    }

    /// <summary>
    /// Rejects the connection request and sends a disconnect message to the client.
    /// </summary>
    /// <param name="reason">The reason for rejecting the connection.</param>
    public void Reject(DisconnectPacket.DisconnectReason reason = DisconnectPacket.DisconnectReason.Ok)
    {
        _server.DenyConnection(this, reason);
    }
}
