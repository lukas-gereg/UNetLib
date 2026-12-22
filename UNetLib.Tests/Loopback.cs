using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Tests;

internal sealed class Loopback : IDisposable
{
    public UdpClient Socket { get; } = new(new IPEndPoint(IPAddress.Loopback, 0));

    public IPEndPoint Endpoint
    {
        get { return (IPEndPoint)Socket.Client.LocalEndPoint!; }
    }

    public int Available
    {
        get { return Socket.Available; }
    }

    public Listener Listener { get; } = new();
    public UNetServer Server { get; }

    public Loopback(params QosType[] channels) : this(new ConnectionConfig { Channels = [.. channels] })
    {
    }

    public Loopback(ConnectionConfig config)
    {
        Server = new UNetServer(config, Listener);
        Server.Start(0);
    }

    public UNetClient CreateClient(IPEndPoint? destination = null)
    {
        return new(Server, destination ?? Endpoint, 1, 1, 1, 1);
    }

    // Most tests use one peer. A second socket exercises independent sessions
    // on the same server and returns the address selected by Start(0).
    public async Task<UNetClient> ConnectAsync(
        ushort session = 111,
        ushort pingId = 0,
        IPEndPoint? endpoint = null)
    {
        var (client, _) = await ConnectSocketAsync(Socket, session, endpoint, pingId);
        return client;
    }

    public async Task<(UNetClient Client, IPEndPoint ServerAddress)> ConnectSocketAsync(
        UdpClient socket,
        ushort session,
        IPEndPoint? endpoint = null,
        ushort pingId = 0)
    {
        endpoint ??= (IPEndPoint)socket.Client.LocalEndPoint!;

        Accept(session, endpoint);
        var challenge = await socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        var reply = TestPackets.ReplyToPing(challenge.Buffer, session, pingId);

        Server.HandleIncomingPacket(reply, endpoint);
        await socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        return (Listener.Connected!, challenge.RemoteEndPoint);
    }

    public void Accept(ushort session, IPEndPoint? endpoint = null)
    {
        Server.HandleIncomingPacket(TestPackets.Request(session), endpoint ?? Endpoint);
        Listener.Requests[^1].Accept();
    }

    public void FillReadAhead(UdpClient socket, IPEndPoint destination, int count)
    {
        // Stage small bursts so a small OS receive buffer cannot drop the tail.
        for (int remaining = count; remaining > 0; remaining -= 32)
        {
            for (int i = 0; i < Math.Min(32, remaining); i++)
            {
                socket.Send(new byte[] { 0 }, destination);
            }

            lock (Server.SendLock)
            {
                Server.BufferPendingDatagrams();
            }
        }
    }

    public async Task<byte[]> Receive()
    {
        return (await Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2))).Buffer;
    }

    public void Dispose()
    {
        Server.Stop();
        Socket.Dispose();
    }
}

internal sealed class ProbeEndpoint(IPEndPoint peer) : IPEndPoint(peer.Address, peer.Port)
{
    public Action? BeforeSend { get; set; }

    public override SocketAddress Serialize()
    {
        var action = BeforeSend;
        BeforeSend = null;
        action?.Invoke();

        return base.Serialize();
    }
}

internal sealed class Listener : IUNetEventListener
{
    public List<byte> Payloads { get; } = [];

    public int Deliveries
    {
        get { return Payloads.Count; }
    }

    public List<ConnectionRequest> Requests { get; } = [];
    public Action? Requested { get; set; }
    public Action? Initialize { get; set; }

    public void OnConnectionRequest(ConnectionRequest request)
    {
        Requests.Add(request);
        Requested?.Invoke();
    }

    public UNetClient? Connected { get; private set; }

    public void OnClientConnected(UNetClient client)
    {
        Connected = client;
        Initialize?.Invoke();
    }

    public int Disconnections { get; private set; }
    public Action? Disconnected { get; set; }

    public void OnClientDisconnected(UNetClient client, DisconnectPacket.DisconnectReason reason)
    {
        Disconnections++;
        Disconnected?.Invoke();
    }

    public ArraySegment<byte> LastPayload { get; private set; }
    public Action? Reply { get; set; }

    public void OnNetworkReceive(UNetClient client, ArraySegment<byte> data, byte channelId)
    {
        LastPayload = data;
        Payloads.Add(data[0]);
        Reply?.Invoke();
    }
}
