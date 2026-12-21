using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;
using static UNetLib.Tests.TestPackets;

namespace UNetLib.Tests;

public class HandshakeTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ExpiredHandshake_DuplicateConnectDoesNotSendAnotherChallenge(bool replyQueued)
    {
        using var peer = new Loopback(new ConnectionConfig { DisconnectTimeout = 150 });

        peer.Accept(111);
        var initial = await peer.Socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));

        await Task.Delay(200);

        peer.Socket.Send(Request(111), initial.RemoteEndPoint);

        if (replyQueued)
        {
            peer.Socket.Send(ReplyToPing(initial.Buffer, 111), initial.RemoteEndPoint);
        }

        peer.Server.Update();

        var response = await peer.Receive();

        if (replyQueued)
        {
            await Assert.That(peer.Listener.Connected!.State)
                .IsEqualTo(UNetClient.ConnectionState.Connected);
            await Assert.That(response[2]).IsEqualTo((byte)SystemPacket.SystemRequestType.Ping);
        }
        else
        {
            await Assert.That(response[2]).IsEqualTo((byte)SystemPacket.SystemRequestType.Disconnect);

            var close = new DisconnectPacket();
            close.Deserialize(new LLNetworkReader(response));

            await Assert.That(close.Reason).IsEqualTo(DisconnectPacket.DisconnectReason.Timeout);
        }

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task Handshake_RejectsStaleControlPacketsAndReusesPendingConnection()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = peer.Endpoint;
        var request = new ConnectPacket
        {
            RequestType = SystemPacket.SystemRequestType.ConnectRequest,
            SessionId = 222,
            LocalConnectionId = 1
        };

        peer.Accept(request.SessionId);
        var initial = await peer.Receive();

        request.SessionId = 111;
        peer.Server.HandleIncomingPacket(Serialize(request), endpoint);
        peer.Server.HandleIncomingPacket(ReplyToPing(initial, 111), endpoint);

        await Assert.That(peer.Listener.Connected).IsNull();
        await Assert.That(peer.Available).IsEqualTo(0);

        request.SessionId = 222;
        peer.Server.HandleIncomingPacket(Serialize(request), endpoint);
        var retry = await peer.Receive();

        await Assert.That(retry.AsSpan(5, 6).SequenceEqual(initial.AsSpan(5, 6))).IsTrue();

        var reply = ReplyToPing(retry, 222);
        reply[^1] ^= 1;
        peer.Server.HandleIncomingPacket(reply, endpoint);

        await Assert.That(peer.Listener.Connected).IsNull();

        peer.Server.HandleIncomingPacket(ReplyToPing(initial, 222), endpoint);
        await peer.Receive();

        var disconnect = new DisconnectPacket
        {
            RequestType = SystemPacket.SystemRequestType.Disconnect,
            SessionId = 111,
            LocalConnectionId = 1,
            RemoteConnectionId = 1
        };

        peer.Server.HandleIncomingPacket(Serialize(disconnect), endpoint);

        await Assert.That(peer.Listener.Connected!.State).IsEqualTo(UNetClient.ConnectionState.Connected);

        disconnect.SessionId = 222;
        peer.Server.HandleIncomingPacket(Serialize(disconnect), endpoint);

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
    }

    [Test]
    public async Task EarlyReliablePacket_WaitsForRetryAfterHandshake()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = peer.Endpoint;

        peer.Accept(111);
        var ping = await peer.Receive();

        var data = ReliablePacket(1, [0, 0, 6, 0, 1, 42]);
        peer.Server.HandleIncomingPacket(data, endpoint);

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(0);
        await Assert.That(peer.Available).IsEqualTo(0);

        peer.Server.HandleIncomingPacket(ReplyToPing(ping, 111), endpoint);
        await peer.Receive();

        data[3]++;
        peer.Server.HandleIncomingPacket(data, endpoint);
        peer.Server.HandleIncomingPacket(data, endpoint);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 42 })).IsTrue();
        await Assert.That(peer.Available).IsGreaterThan(0);
    }

    [Test]
    public async Task DuplicateConnectDuringDeferredAcceptance_PreservesConnectedClient()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = peer.Endpoint;
        var connect = Request(111);

        peer.Server.HandleIncomingPacket(connect, endpoint);
        peer.Server.HandleIncomingPacket(connect, endpoint);

        peer.Listener.Requests[0].Accept();
        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 111), endpoint);
        await peer.Receive();

        peer.Listener.Requests[^1].Accept();

        await Assert.That(peer.Available).IsEqualTo(0);

        peer.Server.HandleIncomingPacket(ReliablePacket(1, [0, 0, 6, 0, 1, 42]), endpoint);

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(1);
        await Assert.That(peer.Listener.Requests.Count).IsEqualTo(1);
    }

    [Test]
    public async Task SupersededConnectionDecisions_CannotAcceptOrRejectNewSession()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = peer.Endpoint;

        // Delayed retries from both older sessions must leave session 3 active.
        foreach (ushort session in new ushort[] { 1, 2, 3, 1, 2 })
        {
            peer.Server.HandleIncomingPacket(Serialize(new ConnectPacket
            {
                RequestType = SystemPacket.SystemRequestType.ConnectRequest,
                SessionId = session,
                LocalConnectionId = 1
            }), endpoint);
        }

        await Assert.That(peer.Listener.Requests.Count).IsEqualTo(3);

        peer.Listener.Requests[0].Accept();
        peer.Listener.Requests[1].Reject();

        await Assert.That(peer.Available).IsEqualTo(0);

        peer.Listener.Requests[2].Accept();
        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 3), endpoint);
        await peer.Receive();

        peer.Listener.Requests[2].Reject();

        await Assert.That(peer.Listener.Connected!.RemoteSessionId).IsEqualTo((ushort)3);
        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task FailedRequestCallback_AllowsRetryAndInvalidatesRetainedDecision()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = peer.Endpoint;
        var connect = Request(111);

        peer.Listener.Requested = () => throw new InvalidOperationException();

        await Assert.That(() => peer.Server.HandleIncomingPacket(connect, endpoint))
            .Throws<InvalidOperationException>();

        peer.Listener.Requested = null;
        peer.Server.HandleIncomingPacket(connect, endpoint);

        await Assert.That(peer.Listener.Requests.Count).IsEqualTo(2);

        peer.Listener.Requests[0].Accept();

        await Assert.That(peer.Available).IsEqualTo(0);

        peer.Listener.Requests[1].Accept();
        peer.Server.HandleIncomingPacket(ReplyToPing(await peer.Receive(), 111), endpoint);

        await Assert.That(peer.Listener.Connected).IsNotNull();
    }

    [Test]
    public async Task FailedClientInitialization_DisconnectsWithoutAcknowledgingData()
    {
        using var peer = new Loopback(QosType.Reliable);
        var endpoint = peer.Endpoint;
        peer.Accept(111);

        var ping = ReplyToPing(await peer.Receive(), 111);
        var data = ReliablePacket(1, [0, 0, 6, 0, 1, 42]);

        peer.Listener.Initialize = () =>
        {
            peer.Server.HandleIncomingPacket(data, endpoint);
            throw new InvalidOperationException();
        };

        await Assert.That(() => peer.Server.HandleIncomingPacket(ping, endpoint))
            .Throws<InvalidOperationException>();

        peer.Server.HandleIncomingPacket(ping, endpoint);
        peer.Server.HandleIncomingPacket(data, endpoint);

        await Assert.That(peer.Listener.Deliveries).IsEqualTo(0);
        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
        await Assert.That(peer.Listener.Connected!.State)
            .IsEqualTo(UNetClient.ConnectionState.Disconnected);

        var disconnect = await peer.Receive();

        await Assert.That(disconnect[2]).IsEqualTo((byte)SystemPacket.SystemRequestType.Disconnect);
        await Assert.That(peer.Available).IsEqualTo(0);
    }
}
