using System.Net.Sockets;
using UNetLib.Channel;
using UNetLib.LLAPI;

namespace UNetLib.Tests;

public class FragmentSendTests
{
    [Test]
    public async Task FragmentRetry_OwnsItsBytesAfterBufferReuse()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            FragmentSize = 3
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        byte[] data = [1, 2, 3, 4];
        client.SendByChannel(data, 0);
        Array.Clear(data);

        client.ProcessAcks(2, 0xFFFFFFFD);
        var first = await peer.Receive();
        var second = await peer.Receive();
        var retry = await peer.Receive();

        await Assert.That(first.AsSpan(20).SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
        await Assert.That(second.AsSpan(20).SequenceEqual(new byte[] { 4 })).IsTrue();
        await Assert.That(retry.AsSpan(4).SequenceEqual(first.AsSpan(4))).IsTrue();
    }

    [Test]
    public async Task FragmentBudget_RejectsBeforeFirstDatagram()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            FragmentSize = 1,
            MaxQueuedBytes = 32
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        await Assert.That(() => client.SendByChannel(new byte[33], 0)).Throws<SocketException>();
        await Assert.That(peer.Available).IsEqualTo(0);

        for (int group = 1; group <= 2; group++)
        {
            client.SendByChannel(new byte[32], 0);

            for (int i = 0; i < 32; i++)
            {
                await peer.Receive();
            }

            client.ProcessAcks((ushort)(32 * group), uint.MaxValue);
        }
    }

    [Test]
    public async Task FragmentSend_ResumesAfterSocketFailureAndWindowBoundary()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            FragmentSize = 1,
            ResendTimeout = 60000
        };

        using var peer = new Loopback(config);
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = peer.CreateClient(endpoint);

        var payload = Enumerable.Range(0, 35).Select(i => (byte)i).ToArray();
        client.SendByChannel(payload, 0);
        Array.Clear(payload);

        async Task Check(int index)
        {
            var packet = await peer.Receive();

            await Assert.That(packet.AsSpan(15).SequenceEqual(new byte[]
                { 0, (byte)(index + 1), 1, (byte)index, 35, (byte)index })).IsTrue();
        }

        for (var i = 0; i < 32; i++)
        {
            await Check(i);
        }

        await Assert.That(peer.Available).IsEqualTo(0);

        endpoint.BeforeSend = () =>
        {
            endpoint.BeforeSend = () => throw new SocketException((int)SocketError.NetworkUnreachable);
        };

        client.ProcessAcks(32, uint.MaxValue);
        await Check(32);

        await Assert.That(peer.Available).IsEqualTo(0);

        client.Update();
        await Check(33);
        await Check(34);
    }

    [Test]
    public async Task FragmentGroup_WrapsToOneAndSurvivesFirstSendFailure()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            FragmentSize = 1
        };

        using var peer = new Loopback(config);
        var endpoint = new ProbeEndpoint(peer.Endpoint);
        var client = peer.CreateClient(endpoint);

        for (ushort group = 1; group <= byte.MaxValue; group++)
        {
            client.SendByChannel([11], 0);

            await Assert.That((await peer.Receive())[17]).IsEqualTo((byte)group);

            client.ProcessAcks(group, uint.MaxValue);
        }

        endpoint.BeforeSend = () => throw new SocketException((int)SocketError.MessageSize);

        await Assert.That(() => client.SendByChannel([21, 22], 0)).Throws<SocketException>();

        client.SendByChannel([21, 22], 0);

        await Assert.That((await peer.Receive()).AsSpan(15).SequenceEqual(
            new byte[] { 1, 0, 1, 0, 2, 21 })).IsTrue();
        await Assert.That((await peer.Receive()).AsSpan(15).SequenceEqual(
            new byte[] { 1, 1, 1, 1, 2, 22 })).IsTrue();
    }

    [Test]
    public async Task QueuedFrame_KeepsValidatedFragmentSizeAcrossWindowChanges()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            FragmentSize = 2
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        client.SendByChannel(new byte[64], 0);

        for (int i = 0; i < 32; i++)
        {
            await peer.Receive();
        }

        var error = await Assert.That(() => client.SendByChannel(new byte[257], 0)).Throws<SocketException>();

        await Assert.That(error!.SocketErrorCode).IsEqualTo(SocketError.MessageSize);

        var data = Enumerable.Range(0, 256).Select(i => (byte)i).ToArray();
        client.SendByChannel(data, 0);
        config.FragmentSize = 1;

        for (int i = 0; i < 128; i++)
        {
            if (i % 32 == 0)
            {
                client.ProcessAcks((ushort)(32 + i), uint.MaxValue);
            }

            var part = await peer.Receive();

            await Assert.That(part.AsSpan(17).SequenceEqual(new byte[]
                { 2, (byte)i, 128, data[2 * i], data[2 * i + 1] })).IsTrue();
        }

        client.ProcessAcks(160, uint.MaxValue);
        client.SendByChannel([11, 12], 0);
        var next = await peer.Receive();

        await Assert.That(next.AsSpan(17).SequenceEqual(new byte[] { 3, 0, 2, 11 })).IsTrue();
    }
}
