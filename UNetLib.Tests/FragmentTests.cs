using System.Net;
using UNetLib.Channel;
using UNetLib.LLAPI;

namespace UNetLib.Tests;

public class FragmentTests
{
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task NextGroup_ReclaimsAbandonedPrefixBeforeCheckingBudget(
        bool earlierGap,
        bool reverse)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented, QosType.Reliable],
            MaxBufferedReceiveBytes = 4
        });
        var client = peer.CreateClient();

        void OtherChannel()
        {
            client.ProcessDataPacket([1, 0, 6, 0, 1, 99]);
        }

        if (!earlierGap)
        {
            OtherChannel();
        }

        byte[] abandoned = [0, 0, 11, 0, 2, 1, 0, 2, 11, 12, 13];
        byte[] replacement = [0, 0, 11, 0, 3, 2, 0, 2, 21, 22, 23];

        if (reverse)
        {
            client.ProcessDataPacket(replacement);
            client.ProcessDataPacket(abandoned);
        }
        else
        {
            client.ProcessDataPacket(abandoned);
            client.ProcessDataPacket(replacement);
        }

        if (earlierGap)
        {
            OtherChannel();
        }

        ReceiveFragment(client, 4, 2, 1, 2, 24);

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(0);
        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 99, 21 })).IsTrue();
        await Assert.That(peer.Listener.LastPayload.SequenceEqual(
            new byte[] { 21, 22, 23, 24 })).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BufferedPrefix_TooFewMissingIdsForItsTail_ReleasesCapacity(bool fillOnOtherChannel)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented, QosType.Reliable],
            MaxBufferedReceiveMessages = 3,
            MaxBufferedReceiveBytes = 9
        });
        var client = peer.CreateClient();

        // The sender abandoned group 1 after two pieces. ID 2 is still in flight.
        ReceiveFragment(client, 1, 1, 0, 3, 11, 12, 13);

        byte start = 3;
        var expectedDeliveries = 1;
        if (fillOnOtherChannel)
        {
            start = 4;
            expectedDeliveries = 2;
        }

        ReceiveFragment(client, start, 2, 0, 3, 21, 22, 23);

        if (fillOnOtherChannel)
        {
            client.ProcessDataPacket([1, 0, 6, 0, 3, 99]);
        }

        ReceiveFragment(client, (byte)(start + 1), 2, 1, 3, 24, 25, 26);
        ReceiveFragment(client, (byte)(start + 2), 2, 2, 3, 27, 28, 29);
        ReceiveFragment(client, 2, 1, 1, 3, 14, 15, 16);

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(0);
        await Assert.That(peer.Listener.Deliveries).IsEqualTo(expectedDeliveries);
        await Assert.That(peer.Listener.LastPayload.SequenceEqual(
            new byte[] { 21, 22, 23, 24, 25, 26, 27, 28, 29 })).IsTrue();
    }

    [Test]
    [Arguments(false, 10, 4)]
    [Arguments(true, 4, 10)]
    public async Task BufferedGapFill_ReclaimsAbandonedFragmentsBeforeReserving(
        bool otherChannel,
        int messageLimit,
        int byteLimit)
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented, QosType.ReliableSequenced],
            MaxBufferedReceiveMessages = messageLimit,
            MaxBufferedReceiveBytes = byteLimit
        });
        var client = peer.CreateClient();

        void Part(byte id, byte group, byte index)
        {
            ReceiveFragment(client, id, group, index, 4, id);
        }

        Part(1, 1, 0);
        Part(2, 1, 1);

        Part(5, 3, 0);
        Part(6, 3, 1);

        // The buffer is full. ID 4 needs a slot and proves that IDs 3 and 4
        // cannot both be the missing suffix of group 1.
        byte[] expected;
        if (otherChannel)
        {
            client.ProcessDataPacket([1, 0, 7, 0, 4, 2, 4]);
            client.ProcessDataPacket([1, 0, 7, 0, 3, 1, 3]);
            expected = [3, 4, 5];
        }
        else
        {
            ReceiveFragment(client, 4, 2, 1, 2, 4);
            ReceiveFragment(client, 3, 2, 0, 2, 3);
            expected = [3, 5];
        }

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(0);

        if (!otherChannel)
        {
            await Assert.That(peer.Listener.LastPayload.SequenceEqual(new byte[] { 3, 4 })).IsTrue();
        }

        Part(7, 3, 2);
        Part(8, 3, 3);

        await Assert.That(peer.Listener.Payloads.SequenceEqual(expected)).IsTrue();
        await Assert.That(peer.Listener.LastPayload.SequenceEqual(new byte[] { 5, 6, 7, 8 })).IsTrue();
    }

    [Test]
    public async Task BufferedGapFill_CannotEvictItsOwnIncompleteMessage()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented],
            MaxBufferedReceiveMessages = 3
        });
        var client = peer.CreateClient();

        void Part(byte id, byte group, byte index)
        {
            ReceiveFragment(client, id, group, index, 3, id);
        }

        Part(1, 1, 0);

        Part(4, 2, 0);
        Part(5, 2, 1);

        Part(2, 1, 1); // Group 1 can still finish with ID 3. Both groups need their slots.

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(1);
    }

    [Test]
    public async Task LateStart_CanStillUseABufferedTailAndAMissingMiddleFragment()
    {
        var listener = new Listener();
        var client = Receiver(listener);

        ReceiveFragment(client, 4, 1, 2, 3, 33);
        ReceiveFragment(client, 5, 2, 0, 1, 44);

        ReceiveFragment(client, 2, 1, 0, 3, 11);
        ReceiveFragment(client, 3, 1, 1, 3, 22);

        await Assert.That(listener.Payloads.SequenceEqual(new byte[] { 44, 11 })).IsTrue();
        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 11, 22, 33 })).IsTrue();
    }

    [Test]
    public async Task GapBetweenStarts_AllowsAssemblyBeforeReleasingTheEarlierGroup()
    {
        var listener = new Listener();
        var client = Receiver(listener);

        // ID 1 remains missing. ID 3 could still contain a different fragment start.
        ReceiveFragment(client, 2, 1, 0, 2, 11);
        ReceiveFragment(client, 4, 1, 1, 2, 22);
        ReceiveFragment(client, 5, 2, 0, 1, 33);

        await Assert.That(listener.Payloads.Single()).IsEqualTo((byte)33);

        client.ProcessDataPacket([1, 0, 6, 0, 3, 99]);

        await Assert.That(listener.Payloads.SequenceEqual(new byte[] { 33, 99, 11 })).IsTrue();
        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 11, 22 })).IsTrue();
    }

    [Test]
    public async Task UnrelatedFragmentGap_DoesNotPinAnAbandonedPrefix()
    {
        using var peer = new Loopback(new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented, QosType.Reliable],
            MaxBufferedReceiveMessages = 3
        });
        var client = peer.CreateClient();

        void Part(byte id, byte group, byte index)
        {
            ReceiveFragment(client, id, group, index, 2, id);
        }

        Part(1, 1, 0); // Abandoned when group 2 starts.

        Part(4, 3, 0);
        Part(6, 3, 1); // Group 3 must wait until we know what ID 5 contains.

        Part(2, 2, 0);
        client.ProcessDataPacket([1, 0, 6, 0, 5, 5]);
        Part(3, 2, 1);

        await Assert.That(peer.Listener.Disconnections).IsEqualTo(0);
        await Assert.That(peer.Listener.Payloads.SequenceEqual(new byte[] { 5, 4, 2 })).IsTrue();
        await Assert.That(peer.Listener.LastPayload.SequenceEqual(new byte[] { 2, 3 })).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task InterleavedReliableIds_ReassembleInFragmentOrder(bool reverse)
    {
        var listener = new Listener();
        var client = Receiver(listener);

        byte[] firstArrival = [0, 0, 9, 0, 1, 1, 0, 2, 11];
        byte[] lastArrival = [0, 0, 9, 0, 3, 1, 1, 2, 22];

        if (reverse)
        {
            (firstArrival, lastArrival) = (lastArrival, firstArrival);
        }

        client.ProcessDataPacket(firstArrival);
        client.ProcessDataPacket(new byte[] { 1, 0, 6, 0, 2, 99 });
        client.ProcessDataPacket(lastArrival);

        await Assert.That(listener.Deliveries).IsEqualTo(2);
        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 11, 22 })).IsTrue();
    }

    [Test]
    public async Task InterleavedFragmentGap_RechecksWhenAnotherChannelFillsTheGap()
    {
        var listener = new Listener();
        var client = Receiver(listener);

        ReceiveFragment(client, 1, 1, 0, 2, 11);
        client.ProcessDataPacket(new byte[] { 0, 0, 9, 1, 1, 1, 1, 2, 22 });

        await Assert.That(listener.Deliveries).IsEqualTo(0);

        for (int id = 2; id <= 256; id++)
        {
            client.ProcessDataPacket(new byte[] { 1, 0, 6, (byte)(id >> 8), (byte)id, 99 });
        }

        await Assert.That(listener.Deliveries).IsEqualTo(256);
        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 11, 22 })).IsTrue();
    }

    [Test]
    public async Task ReusedFragmentGroup_DoesNotMixGenerations()
    {
        var listener = new Listener();
        var client = Receiver(listener);

        void Fragment(int id, int group, byte index, byte amount, byte value)
        {
            client.ProcessDataPacket(new byte[]
                { 0, 0, 9, (byte)(id >> 8), (byte)id, (byte)group, index, amount, value });
        }

        Fragment(1, 1, 0, 2, 11);

        for (var group = 2; group <= 256; group++)
        {
            Fragment(group + 1, group, 0, 1, 12);
        }

        Fragment(259, 1, 1, 2, 22);

        await Assert.That(listener.Deliveries).IsEqualTo(255);

        Fragment(258, 1, 0, 2, 21);

        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 21, 22 })).IsTrue();

        Fragment(2, 1, 1, 2, 13);

        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 11, 13 })).IsTrue();
    }

    [Test]
    public async Task SkippedFragmentGroups_CannotMergeOldPrefixWithNewSuffix()
    {
        var listener = new Listener();
        var client = Receiver(listener);

        void Fragment(int id, int group, byte index, byte count, byte value)
        {
            client.ProcessDataPacket(new byte[]
                { 0, 0, 9, (byte)(id >> 8), (byte)id, (byte)group, index, count, value });
        }

        Fragment(1, 1, 0, 2, 11);

        // A legacy sender abandoned group 1 and skipped groups 2 and 3.
        for (int id = 2; id <= 254; id++)
        {
            Fragment(id, id + 2, 0, 1, 13);
        }

        Fragment(256, 1, 1, 2, 22);

        await Assert.That(listener.Deliveries).IsEqualTo(253);

        Fragment(255, 1, 0, 2, 21);

        await Assert.That(listener.Deliveries).IsEqualTo(254);
        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 21, 22 })).IsTrue();
    }

    [Test]
    public async Task RollingGaps_ReleaseOlderAbandonedFragments()
    {
        var client = Receiver(new Listener());
        var channel = (ReliableFragmentedChannel)client.GetChannel(0);

        void Start(int id)
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 9, (byte)(id >> 8), (byte)id, (byte)id, 0, 2, 11 });
        }

        Start(1);
        Start(3);

        for (int id = 5; id <= 771; id += 2)
        {
            Start(id);
            Start(id - 3);
        }

        await Assert.That(channel.PendingGroupCount).IsEqualTo(2);

        Start(770);

        await Assert.That(channel.PendingGroupCount).IsEqualTo(1);
    }

    [Test]
    public async Task AbandonedFragments_AreReleasedAfterNextStartAndGapClosure()
    {
        var listener = new Listener();
        var client = Receiver(listener);
        var channel = (ReliableFragmentedChannel)client.GetChannel(0);

        void Start(int id, byte count)
        {
            client.ProcessDataPacket(new byte[]
                { 0, 0, 9, (byte)(id >> 8), (byte)id, (byte)id, 0, count, 11 });
        }

        for (int id = 1; id <= 768; id++)
        {
            Start(id, 2);
        }

        Start(770, 1);

        await Assert.That(channel.PendingGroupCount).IsEqualTo(1);

        client.ProcessDataPacket(new byte[] { 1, 0, 6, 3, 1, 42 });

        await Assert.That(channel.PendingGroupCount).IsEqualTo(0);
        await Assert.That(listener.Deliveries).IsEqualTo(2);
    }

    [Test]
    public async Task LateFirstFragment_CompletesBeforeAbandonedGroupCleanup()
    {
        var listener = new Listener();
        var client = Receiver(listener);

        ReceiveFragment(client, 2, 1, 1, 2, 22);
        ReceiveFragment(client, 3, 2, 0, 1, 33);

        ReceiveFragment(client, 1, 1, 0, 2, 11);

        await Assert.That(listener.LastPayload.SequenceEqual(new byte[] { 11, 22 })).IsTrue();
    }

    [Test]
    public async Task CrossChannelGapFill_CoalescesFragmentStartsBehindEarlierGap()
    {
        var listener = new Listener();
        var client = Receiver(listener);
        var channel = (ReliableFragmentedChannel)client.GetChannel(0);

        for (int id = 2; id <= 4096; id += 2)
        {
            client.ProcessDataPacket(new byte[] { 0, 0, 9, (byte)(id >> 8), (byte)id, (byte)id, 0, 1, 77 });

            if (id == 2)
            {
                continue;
            }

            client.ProcessDataPacket(new byte[] { 1, 0, 6, (byte)((id - 1) >> 8), (byte)(id - 1), 88 });
        }

        await Assert.That(listener.Deliveries).IsEqualTo(4095);
        await Assert.That(channel.PendingStartCount).IsEqualTo(1);

        client.ProcessDataPacket(new byte[] { 1, 0, 6, 0, 1, 88 });

        await Assert.That(channel.PendingStartCount).IsEqualTo(0);
    }

    [Test]
    public async Task SingleGap_CoalescesDeliveredFragmentStarts()
    {
        var listener = new Listener();
        var client = Receiver(listener);
        var channel = (ReliableFragmentedChannel)client.GetChannel(0);

        void Single(int id)
        {
            client.ProcessDataPacket(new byte[]
                { 0, 0, 9, (byte)(id >> 8), (byte)id, (byte)id, 0, 1, 77 });
        }

        for (int id = 2; id <= 4097; id++)
        {
            Single(id);
        }

        await Assert.That(listener.Deliveries).IsEqualTo(4096);
        await Assert.That(channel.PendingStartCount).IsEqualTo(1);

        Single(1);

        await Assert.That(channel.PendingStartCount).IsEqualTo(0);
    }

    // Use the client's own channels so gap fills exercise the real cross-channel dispatch.
    private static UNetClient Receiver(Listener listener)
    {
        var config = new ConnectionConfig
        {
            Channels = [QosType.ReliableFragmented, QosType.Reliable]
        };

        return new UNetClient(
            new UNetServer(config, listener),
            new IPEndPoint(IPAddress.Loopback, 1),
            1, 1, 1, 1);
    }

    private static void ReceiveFragment(
        UNetClient client,
        ushort id,
        byte group,
        byte index,
        byte count,
        params byte[] payload)
    {
        // Channel 0 carries the fragment. The length includes its eight-byte header.
        byte[] frame = [0, 0, checked((byte)(8 + payload.Length)), (byte)(id >> 8), (byte)id,
            group, index, count, .. payload];
        client.ProcessDataPacket(frame);
    }
}
