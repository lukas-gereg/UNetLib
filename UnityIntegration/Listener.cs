using UNetLib.LLAPI.Packet;

namespace UNetLib.Unity.Tests;

internal sealed class Listener(Peer[] peers) : IUNetEventListener
{
    public string? Failure { get; private set; }

    public void OnConnectionRequest(ConnectionRequest request)
    {
        if (peers.Any(p => p.Address.Equals(request.RemoteEndPoint)))
        {
            request.Accept();
        }
    }

    public void OnClientConnected(UNetClient client)
    {
        peers.Single(p => p.Address.Equals(client.RemoteEndPoint)).Client = client;
    }

    public void OnClientDisconnected(UNetClient client, DisconnectPacket.DisconnectReason reason)
    {
        Failure = $"Disconnected {client.RemoteEndPoint} ({reason})";
    }

    public void OnNetworkReceive(UNetClient client, ArraySegment<byte> data, byte channelId)
    {
        var peer = peers.Single(p => p.Client == client);

        if (channelId != 0 || !peer.AcceptEcho(data.AsSpan()))
        {
            Failure = $"Unexpected echo ({data.Count} bytes) for {peer}";
        }
    }
}
