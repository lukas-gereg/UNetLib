using System.Net;
using System.Net.Sockets;
using Spectre.Console;
using UNetLib.LLAPI;
using UNetProxy;

namespace UNetLib.Tests;

public class ProxyTests
{
    private static UdpClient Socket()
    {
        return new(new IPEndPoint(IPAddress.Loopback, 0));
    }

    private static IPEndPoint Address(UdpClient socket)
    {
        return (IPEndPoint)socket.Client.LocalEndPoint!;
    }

    private static Task<UdpReceiveResult> Receive(UdpClient socket)
    {
        return socket.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2));
    }

    private static readonly byte[] Ack = TestPackets.ReliablePacket(1, ack: 1);

    private static readonly ProxySettings Settings = new()
    {
        ListenPort = 0,
        TargetHost = "127.0.0.1",
        TargetPort = 0,
        Channels = [QosType.Reliable],
        IdleTimeoutSeconds = 1
    };

    [Test]
    public async Task ServerRestart_ExistingSessionStillForwardsReplies()
    {
        using var listener = Socket();
        using var client = Socket();
        using var target = Socket();
        using var stop = new CancellationTokenSource();

        var address = Address(target);
        await using var session = new UdpSession(Address(client), address, listener,
            new ConnectionConfig { Channels = [QosType.Reliable] }, stop, Settings);

        async Task<IPEndPoint> Echo(UdpClient server)
        {
            await session.OnPacketReceived(Ack, true);
            var request = await Receive(server);
            server.Send(request.Buffer, request.RemoteEndPoint);

            await Assert.That((await Receive(client)).Buffer.SequenceEqual(Ack)).IsTrue();

            return request.RemoteEndPoint;
        }

        var route = await Echo(target);
        target.Close();

        // A send to the closed port surfaces as a reset on the next Windows receive.
        await session.OnPacketReceived(Ack, true);
        await Task.Delay(150);

        using var restarted = new UdpClient(address);

        await Assert.That(await Echo(restarted)).IsEqualTo(route);
    }

    [Test]
    public async Task IdleSessions_ReleaseSocketsWhileServerTrafficKeepsAnotherRouteAlive()
    {
        using var listener = Socket();
        using var target = Socket();
        using var idle = Socket();
        using var active = Socket();

        using var stop = new CancellationTokenSource();
        var proxy = new ProxyCommand();
        var run = proxy.RunAsync(listener, Address(target), Settings, stop);

        IPEndPoint activeRoute;

        try
        {
            idle.Send(Ack, Address(listener));
            var oldRoute = (await Receive(target)).RemoteEndPoint;
            active.Send(Ack, Address(listener));
            activeRoute = (await Receive(target)).RemoteEndPoint;

            await Assert.That(proxy.SessionCount).IsEqualTo(2);

            // No new traffic arrives at the listener during expiry.
            for (var i = 0; i < 30 && proxy.SessionCount == 2; i++)
            {
                target.Send(Ack, activeRoute);

                await Assert.That((await Receive(active)).Buffer.SequenceEqual(Ack)).IsTrue();

                await Task.Delay(100);
            }

            await Assert.That(proxy.SessionCount).IsEqualTo(1);

            using var reclaimed = new UdpClient(oldRoute);
            active.Send(Ack, Address(listener));

            await Assert.That((await Receive(target)).RemoteEndPoint).IsEqualTo(activeRoute);
        }
        finally
        {
            stop.Cancel();
            await run.WaitAsync(TimeSpan.FromSeconds(2));
        }

        await Assert.That(proxy.SessionCount).IsEqualTo(0);

        using var released = new UdpClient(activeRoute);
    }

    [Test]
    public async Task Logging_RespectsPackedFrameAndFragmentBoundaries()
    {
        using var output = new StringWriter();
        var console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(output),
            Ansi = AnsiSupport.No
        });
        var config = new ConnectionConfig
        {
            Channels = [QosType.Reliable, QosType.ReliableFragmented, QosType.UnreliableFragmented]
        };

        var log = new PacketLogger(console, config, Settings);
        var endpoint = new IPEndPoint(IPAddress.Loopback, 1);

        // The middle frame happens to look like an HLAPI message. It is only
        // one piece, and the next complete frame still needs to be decoded.
        log.Write([.. Ack,
            0, 0x80, 10, 0, 1, 4, 0, 0, 35, 0,
            2, 0, 10, 7, 1, 2, 0, 0, 45, 0,
            1, 0, 12, 0, 2, 8, 0, 1, 0, 0, 36, 0], endpoint, endpoint, true);

        var text = output.ToString();

        await Assert.That(text).Contains("HLAPI Message: ReadyMessage");
        await Assert.That(text).Contains("FragmentIndex=1");
        await Assert.That(text).Contains("FragmentCount=2");
        await Assert.That(text).Contains("HLAPI Message: NotReadyMessage");
        await Assert.That(text.Split("HLAPI Message:").Length).IsEqualTo(3);
    }
}
