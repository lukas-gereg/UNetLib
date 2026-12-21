using System.Net.Sockets;
using UNetLib.LLAPI;

namespace UNetLib.Tests;

public class SendQueueTests
{
    [Test]
    public async Task FailedReliableSend_DoesNotRetryOrConsumeSequence()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced],
            ResendTimeout = 0
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        // With the header this exceeds the maximum IPv4 UDP payload.
        await Assert.That(() => client.SendByChannel(new byte[65500], 0)).Throws<SocketException>();

        client.Update();
        client.Update();

        client.SendByChannel([42], 0);
        var packet = await peer.Receive();

        await Assert.That(packet.AsSpan(15).SequenceEqual(new byte[] { 0, 1, 1, 42 })).IsTrue();
    }

    [Test]
    public async Task RetrySocketFailure_KeepsMessagePendingAndContinuesWithOtherMessages()
    {
        var config = new ConnectionConfig { Channels = [QosType.Reliable], ResendTimeout = 0 };

        using var peer = new Loopback(config);
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = peer.CreateClient(endpoint);

        client.SendByChannel([11], 0);
        client.SendByChannel([22], 0);

        await peer.Receive();
        await peer.Receive();

        endpoint.BeforeSend = () => throw new SocketException((int)SocketError.NetworkUnreachable);

        client.Update();

        var successful = await peer.Receive();

        await Assert.That(successful[^1]).IsEqualTo((byte)22);

        endpoint.BeforeSend = () => throw new SocketException((int)SocketError.NetworkUnreachable);

        client.ProcessAcks(2, 0xFFFFFFFD);

        await Assert.That(peer.Available).IsEqualTo(0);

        client.Update();

        var recovered = await peer.Receive();

        await Assert.That(recovered[^1]).IsEqualTo((byte)11);

        client.ProcessAcks(2, uint.MaxValue);
        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    public async Task DeferredSizeError_RetriesInOrderWithoutSkippingAcceptedFrames()
    {
        var config = new ConnectionConfig { Channels = [QosType.Reliable], ResendTimeout = 0 };

        using var peer = new Loopback(config);
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = peer.CreateClient(endpoint);

        client.SendByChannel([30], 0);
        await peer.Receive();
        endpoint.BeforeSend = () =>
        {
            // Fail the first deferred datagram at the socket, after admission.
            endpoint.BeforeSend = () => throw new SocketException((int)SocketError.MessageSize);

            client.SendByChannel([31], 0);
            client.SendByChannel([32], 0);
        };

        client.Update();

        client.SendByChannel([33], 0);
        client.ProcessAcks(1, uint.MaxValue);

        config.ResendTimeout = 60000;
        client.Update();

        foreach (byte value in new byte[] { 30, 31, 32, 33 })
        {
            var packet = await peer.Receive();

            await Assert.That(packet[^1]).IsEqualTo(value);
        }
    }

    [Test]
    public async Task ReliableWindow_WaitsForOldestAckAcrossChannels()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced, QosType.Reliable, QosType.Unreliable]
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        for (int id = 1; id <= 32; id++)
        {
            client.SendByChannel([(byte)id], (byte)(id % 2));
            await peer.Receive();
        }

        byte[] data = [42];
        client.SendByChannel(data, 0);
        data[0] = 0;

        await Assert.That(peer.Available).IsEqualTo(0);

        client.SendByChannel([77], 2);
        var unreliable = await peer.Receive();

        await Assert.That(unreliable[^1]).IsEqualTo((byte)77);

        client.ProcessAcks(32, 0x7FFFFFFF);

        var retry = await peer.Receive();

        await Assert.That(retry[^1]).IsEqualTo((byte)1);
        await Assert.That(peer.Available).IsEqualTo(0);

        client.ProcessAcks(1, uint.MaxValue);

        var released = await peer.Receive();

        await Assert.That(released.AsSpan(15).SequenceEqual(new byte[] { 0, 33, 17, 42 })).IsTrue();
    }

    [Test]
    [Arguments(1, 100)]
    [Arguments(100, 2)]
    public async Task QueueLimit_RejectsNewestAndReleasesCapacityAfterAck(int messages, int bytes)
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            MaxQueuedMessages = messages,
            MaxQueuedBytes = bytes
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        for (int id = 1; id <= 32; id++)
        {
            client.SendByChannel([1], 0);
            await peer.Receive();
        }

        client.SendByChannel([33, 99], 0);

        var error = await Assert.That(() => client.SendByChannel([77], 0)).Throws<SocketException>();

        await Assert.That(error!.SocketErrorCode).IsEqualTo(SocketError.NoBufferSpaceAvailable);

        client.ProcessAcks(1, uint.MaxValue);

        var first = await peer.Receive();

        await Assert.That(first.AsSpan(15).SequenceEqual(new byte[] { 0, 33, 33, 99 })).IsTrue();

        client.SendByChannel([34, 88], 0);
        client.ProcessAcks(2, uint.MaxValue);

        var next = await peer.Receive();

        await Assert.That(next.AsSpan(15).SequenceEqual(new byte[] { 0, 34, 34, 88 })).IsTrue();
    }

    [Test]
    [Arguments(QosType.Reliable, 17)]
    [Arguments(QosType.ReliableSequenced, 18)]
    [Arguments(QosType.Unreliable, 9)]
    [Arguments(QosType.UnreliableSequenced, 10)]
    [Arguments(QosType.ReliableFragmented, 20)]
    public async Task PacketSize_IncludesTransportAndChannelHeaders(QosType qos, int overhead)
    {
        var config = new ConnectionConfig { Channels = [qos], FragmentSize = 1500 };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        var error = await Assert.That(() => client.SendByChannel(new byte[1501 - overhead], 0))
     .Throws<SocketException>();

        await Assert.That(error!.SocketErrorCode).IsEqualTo(SocketError.MessageSize);
        await Assert.That(peer.Available).IsEqualTo(0);

        client.SendByChannel(new byte[1500 - overhead], 0);

        await Assert.That((await peer.Receive()).Length).IsEqualTo(1500);
    }

    [Test]
    public async Task FullWindow_RejectsOversizeBeforeEnqueue()
    {
        var config = new ConnectionConfig
        {
            PacketSize = 1200,
            Channels = [QosType.Reliable, QosType.ReliableSequenced]
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        for (int i = 0; i < 32; i++)
        {
            client.SendByChannel([1], 0);
            await peer.Receive();
        }

        await Assert.That(() => client.SendByChannel(new byte[1200 - 17 + 1], 0))
            .Throws<SocketException>();

        await Assert.That(() => client.SendByChannel(new byte[1200 - 18 + 1], 1))
            .Throws<SocketException>();

        client.SendByChannel([7], 1);
        client.ProcessAcks(32, uint.MaxValue);

        var next = await peer.Receive();

        await Assert.That(next.AsSpan(15).SequenceEqual(new byte[] { 0, 33, 1, 7 })).IsTrue();
    }

    [Test]
    public async Task QueueFullInReceiveCallback_DoesNotStrandAcknowledgedMessages()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced],
            MaxQueuedMessages = 1
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        for (int i = 0; i < 32; i++)
        {
            client.SendByChannel([7], 0);
            await peer.Receive();
        }

        client.SendByChannel([8], 0);

        var rejected = 0;

        peer.Listener.Reply = () =>
        {
            try
            {
                client.SendByChannel([9], 0);
            }
            catch (SocketException ex) when (
                ex.SocketErrorCode == SocketError.NoBufferSpaceAvailable)
            {
                rejected++;
                throw;
            }
        };

        client.ProcessDataPacket(new byte[] { 0, 0, 7, 0, 2, 2, 2 });
        client.ProcessDataPacket(new byte[] { 0, 0, 7, 0, 1, 1, 1, 0, 0, 7, 0, 3, 3, 3 });

        await Assert.That(rejected).IsEqualTo(3);
        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
    }

    [Test]
    public async Task DeferredTransientFailure_RetriesInOrderWithinQueueLimit()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            MaxQueuedMessages = 2,
            ResendTimeout = 60000
        };

        using var peer = new Loopback(config);
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = peer.CreateClient(endpoint);

        endpoint.BeforeSend = () =>
        {
            endpoint.BeforeSend = () => throw new SocketException((int)SocketError.NoBufferSpaceAvailable);

            client.SendByChannel([2], 0);
            client.SendByChannel([3], 0);
        };

        client.SendByChannel([1], 0);
        await peer.Receive();

        await Assert.That(peer.Available).IsEqualTo(0);
        await Assert.That(() => client.SendByChannel([4], 0)).Throws<SocketException>();

        client.Update();

        client.SendByChannel([4], 0);

        for (byte i = 2; i <= 4; i++)
        {
            var packet = await peer.Receive();

            await Assert.That(packet.AsSpan(15).SequenceEqual(new byte[] { 0, i, i })).IsTrue();
        }
    }
}
