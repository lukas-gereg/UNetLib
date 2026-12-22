using System.Net;
using System.Net.Sockets;
using UNetLib.HLAPI;
using UNetLib.HLAPI.Messages;
using UNetLib.LLAPI;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Tests;

public class ConcurrentSendTests
{
    [Test]
    public async Task SequentialSends_ReuseAnEmptyMessageWriter()
    {
        using var peer = new Loopback(QosType.Unreliable);
        var client = peer.CreateClient();
        NetworkWriter? first = null;
        NetworkWriter? second = null;

        // Keep both calls on the same thread.
        client.SendByChannel(1, new Message(writer =>
        {
            first = writer;
            writer.Write(1234);
        }), 0);
        client.SendByChannel(2, new Message(writer =>
        {
            second = writer;
            writer.Write((byte)7);
        }), 0);

        await Assert.That(ReferenceEquals(first, second)).IsTrue();
        await peer.Receive();
        var packet = await peer.Receive();
        await Assert.That(packet.AsSpan(9).SequenceEqual(new byte[] { 1, 0, 2, 0, 7 })).IsTrue();
    }

    [Test]
    public async Task SystemPackets_ReuseWriterWithoutChangingEarlierBytes()
    {
        var packet = new TrackedDisconnect();
        var first = MessageSerializer.Serialize(packet);
        var writer = packet.Writer;

        packet.Reason = DisconnectPacket.DisconnectReason.Timeout;
        var second = MessageSerializer.Serialize(packet);

        await Assert.That(ReferenceEquals(writer, packet.Writer)).IsTrue();
        await Assert.That(second.Length).IsEqualTo(first.Length);
        await Assert.That(first[^1]).IsEqualTo((byte)DisconnectPacket.DisconnectReason.Ok);
        await Assert.That(second[^1]).IsEqualTo((byte)DisconnectPacket.DisconnectReason.Timeout);
    }

    [Test]
    public async Task Send_PreservesCallerOwnedWriters()
    {
        using var peer = new Loopback(QosType.Unreliable);
        var client = peer.CreateClient();
        var message = new NetworkWriter();
        var packet = new LLNetworkWriter();
        message.Write((byte)11);
        packet.Write((byte)22);

        client.SendByChannel(1, message, 0);
        client.Send(packet);

        await Assert.That(message.ToArray().Single()).IsEqualTo((byte)11);
        await Assert.That(packet.ToArray().Single()).IsEqualTo((byte)22);
    }

    [Test]
    public async Task NestedSends_KeepFramesSeparateAfterSerializationFailure()
    {
        var config = new ConnectionConfig { Channels = [QosType.Unreliable] };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        var broken = new Message(writer =>
        {
            writer.Write(1234);
            throw new InvalidOperationException();
        });

        await Assert.That(() => client.SendByChannel(1, broken, 0)).Throws<InvalidOperationException>();

        client.SendByChannel(0x1234, new Message(outer =>
        {
            outer.Write((byte)7);
            client.SendByChannel(2, new Message(inner => inner.Write((byte)9)), 0);
            outer.Write((byte)8);
        }), 0);

        var first = await peer.Receive();
        var second = await peer.Receive();

        // Channel and big-endian size precede the little-endian HLAPI frame.
        await Assert.That(first.AsSpan(6).SequenceEqual(
            new byte[] { 0, 0, 8, 1, 0, 2, 0, 9 })).IsTrue();
        await Assert.That(second.AsSpan(6).SequenceEqual(
            new byte[] { 0, 0, 9, 2, 0, 0x34, 0x12, 7, 8 })).IsTrue();
    }

    [Test]
    public async Task RetryScan_AllowsConcurrentReliableSends()
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.Reliable],
            ResendTimeout = 0,
            DisconnectTimeout = 60000
        };

        using var peer = new Loopback(config);
        var client = peer.CreateClient();

        for (int id = 1; id <= 32; id++)
        {
            client.SendByChannel([(byte)id], 0);
        }

        for (int id = 1; id <= 32; id++)
        {
            await peer.Receive();
        }

        using var start = new Barrier(2);
        var sender = Task.Run(() =>
        {
            start.SignalAndWait();

            for (int id = 33; id <= 288; id++)
            {
                client.SendByChannel([(byte)id], 0);
            }
        });
        start.SignalAndWait();
        client.Update();
        await sender;

        // Check the retried window, then release each queued window in order.
        for (int id = 1; id <= 288; id++)
        {
            var packet = await peer.Receive();
            byte[] expected = [(byte)(id >> 8), (byte)id, (byte)id];

            await Assert.That(packet.AsSpan(15).SequenceEqual(expected)).IsTrue();

            if (id % 32 == 0)
            {
                client.ProcessAcks((ushort)id, uint.MaxValue);
            }
        }

        client.Update();

        await Assert.That(peer.Available).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NestedPacketSend_PreservesPayloadAndRetry(bool sameClient)
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableSequenced],
            ResendTimeout = 0
        };

        using var peer = new Loopback(config);
        var address = peer.Endpoint;
        var endpoint = new ProbeEndpoint(address);
        var outer = peer.CreateClient(endpoint);

        var inner = outer;
        if (!sameClient)
        {
            inner = new UNetClient(peer.Server, address, 2, 1, 2, 1);
        }

        endpoint.BeforeSend = () => inner.SendByChannel([99], 0);
        outer.SendByChannel([77], 0);

        var first = await peer.Receive();
        var second = await peer.Receive();
        var original = first;
        if (first[^1] != 77)
        {
            original = second;
        }

        await Assert.That(original[^1]).IsEqualTo((byte)77);
        await Assert.That(first[^1] == 99 || second[^1] == 99).IsTrue();

        if (sameClient)
        {
            await Assert.That(first[16]).IsNotEqualTo(second[16]);
            await Assert.That(first[17]).IsNotEqualTo(second[17]);
        }

        endpoint.BeforeSend = () => outer.SendByChannel([55], 0);
        outer.Update();
        var retry = await peer.Receive();

        await Assert.That(retry.AsSpan(4).SequenceEqual(original.AsSpan(4))).IsTrue();

        if (sameClient)
        {
            var secondRetry = await peer.Receive();

            await Assert.That(secondRetry[^1]).IsEqualTo((byte)99);
        }

        var deferred = await peer.Receive();

        await Assert.That(deferred[^1]).IsEqualTo((byte)55);
    }

    [Test]
    public async Task NestedSendToBusyPeer_CompletesOnBothThreads()
    {
        using var peer = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var address = (IPEndPoint)peer.Client.LocalEndPoint!;
        var endpoint = new ProbeEndpoint(address);

        var server = new UNetServer(new ConnectionConfig { Channels = [QosType.Reliable] }, new Listener());
        var first = new UNetClient(server, endpoint, 1, 1, 1, 1);
        var second = new UNetClient(server, address, 2, 1, 2, 1);

        using var attempting = new ManualResetEventSlim();
        var competing = new Thread(() =>
        {
            attempting.Set();
            second.SendByChannel([2], 0);
        })
        { IsBackground = true };

        endpoint.BeforeSend = () =>
        {
            competing.Start();

            if (!attempting.Wait(2000))
            {
                throw new TimeoutException();
            }

            SpinWait.SpinUntil(() => (competing.ThreadState & ThreadState.WaitSleepJoin) != 0, 100);
            second.SendByChannel([3], 0);
        };

        server.Start(0);

        // Keep the timeout outside the server lock so a lock inversion fails promptly.
        var sending = Task.Run(() => first.SendByChannel([1], 0));
        await sending.WaitAsync(TimeSpan.FromSeconds(4));

        await Assert.That(competing.Join(2000)).IsTrue();

        try
        {
            var values = new List<byte>();

            for (int i = 0; i < 3; i++)
            {
                values.Add((await peer.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(2))).Buffer[^1]);
            }

            await Assert.That(values.Order().SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
        }
        finally
        {
            server.Stop();
        }
    }

    private sealed class TrackedDisconnect : DisconnectPacket
    {
        public LLNetworkWriter? Writer { get; private set; }

        public override void Serialize(LLNetworkWriter writer)
        {
            Writer = writer;
            base.Serialize(writer);
        }
    }

    private sealed class Message(Action<NetworkWriter> serialize) : IMessageBase
    {
        public void Serialize(NetworkWriter writer)
        {
            serialize(writer);
        }

        public void Deserialize(NetworkReader reader)
        {
            throw new NotSupportedException();
        }
    }
}
