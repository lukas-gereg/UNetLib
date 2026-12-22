using System.Diagnostics;
using System.Net;
using UNetLib.LLAPI;

namespace UNetLib.Unity.Tests;

[NotInParallel]
public class UnityTransportTests
{
    private const int ServerPort = 17777;
    private const int SendIntervalMs = 10;
    private const int QuietPeriodMs = 1500;

    [Test]
    public void CleanNetwork_DeliversAllMessages()
    {
        Run(new ProbeScenario(QosType.ReliableSequenced, 320));
    }

    [Test]
    public void SmallReliableBurst_DecodesUnityCombinedFrames()
    {
        Run(new ProbeScenario(QosType.Reliable, 64, BurstSize: 8));
    }

    [Test]
    public void FullUnitySendQueue_RetriesRejectedEchoes()
    {
        Run(new ProbeScenario(QosType.ReliableFragmented, 32, BurstSize: 32));
    }

    [Test]
    public void LossDelayAndDuplication_DeliversAllMessagesInOrder()
    {
        Run(new ProbeScenario(QosType.ReliableSequenced, 320, NetworkCondition.ScheduledFaults));
    }

    [Test]
    public void LostFinalMessage_RetriesWithoutLaterTraffic()
    {
        Run(new ProbeScenario(QosType.ReliableSequenced, 320, NetworkCondition.DropFinalMessage));
    }

    [Test]
    public void FragmentGroupRollover_RetriesLostSecondFragment()
    {
        Run(new ProbeScenario(QosType.ReliableFragmented, 256, NetworkCondition.DropFinalMessage));
    }

    [Test]
    public void LostResponseBurst_RecoversBeyondAckWindow()
    {
        Run(new ProbeScenario(QosType.ReliableSequenced, 320, NetworkCondition.DropResponses));
    }

    [Test]
    public void LostHandshakeResponse_RecoversAndAcceptsUnityDisconnect()
    {
        Run(new ProbeScenario(QosType.ReliableSequenced, 1, NetworkCondition.DropHandshake));
    }

    private static void Run(ProbeScenario scenario)
    {
        var (player, directory) = PrepareRun();

        var endpoint = new IPEndPoint(IPAddress.Loopback, ServerPort);

        using var first = new Peer(1, endpoint, scenario);
        using var second = new Peer(2, endpoint, scenario);
        Peer[] peers = [first, second];

        var listener = new Listener(peers);
        var server = new UNetServer(scenario.CreateConfig(), listener);
        server.Start(endpoint.Port);

        try
        {
            foreach (var peer in peers)
            {
                peer.Start(player, directory);
            }

            ExchangeMessages(server, peers, listener, scenario);

            foreach (var peer in peers)
            {
                peer.Verify();
            }

            if (scenario.QueuePressure && !peers.Any(peer => peer.Retried))
            {
                throw new InvalidOperationException("Unity did not exercise the NoResources retry.");
            }

            if (scenario.Condition == NetworkCondition.DropHandshake)
            {
                VerifyDisconnect(server, first);
            }
        }
        finally
        {
            server.Stop();

            foreach (var peer in peers)
            {
                Console.WriteLine(peer);
            }
        }
    }

    private static (string Player, string Directory) PrepareRun()
    {
        var bin = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", ".."));
        var player = Path.Combine(bin, "UnityProject", "Player", "Probe.exe");

        if (!OperatingSystem.IsWindows())
        {
            Skip.Test("The Unity 5.5 probe requires Windows.");
        }

        if (!File.Exists(player))
        {
            Skip.Test("Build the Unity player with UnityIntegration/Build.ps1.");
        }

        var directory = Directory.CreateDirectory(Path.Combine(bin, "runs", Guid.NewGuid().ToString("N")));
        Console.WriteLine(directory.FullName);

        return (player, directory.FullName);
    }

    private static void ExchangeMessages(
        UNetServer server,
        Peer[] peers,
        Listener listener,
        ProbeScenario scenario)
    {
        var clock = Stopwatch.StartNew();
        long nextSend = 0;
        long? finished = null;

        while (clock.Elapsed.TotalSeconds < 60)
        {
            foreach (var peer in peers)
            {
                peer.Pump();
            }

            server.Update();

            if (listener.Failure != null)
            {
                throw new InvalidOperationException(listener.Failure);
            }

            if (peers.All(peer => peer.Client != null) &&
                clock.ElapsedMilliseconds >= nextSend)
            {
                foreach (var peer in peers)
                {
                    peer.SendBurst();
                }

                nextSend = clock.ElapsedMilliseconds + SendIntervalMs;
            }

            // Keep pumping after the last echo to detect duplicate delivery or ongoing retries.
            if (peers.All(peer => peer.Received == scenario.MessageCount))
            {
                finished ??= clock.ElapsedMilliseconds;

                if (clock.ElapsedMilliseconds - finished > QuietPeriodMs)
                {
                    return;
                }
            }

            Thread.Sleep(1);
        }

        throw new TimeoutException("Missing connection or echo.");
    }

    private static void VerifyDisconnect(UNetServer server, Peer first)
    {
        first.RequestDisconnect();

        var clock = Stopwatch.StartNew();

        while (first.Client!.State != UNetClient.ConnectionState.Disconnected &&
               clock.ElapsedMilliseconds < 3000)
        {
            first.Pump();
            server.Update();

            Thread.Sleep(1);
        }

        if (!first.SawDisconnect ||
            first.Client.State != UNetClient.ConnectionState.Disconnected)
        {
            throw new InvalidOperationException("Unity disconnect was not processed.");
        }
    }
}
