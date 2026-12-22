using System.Diagnostics;
using System.Net;

namespace UNetLib.Unity.Tests;

// Owns one Unity process and checks the contents and ordering of its echoes.
// Network faults are applied by the relay between the player and server.
internal sealed class Peer(int id, IPEndPoint server, ProbeScenario scenario) : IDisposable
{
    private readonly ProbeRelay _relay = new(id, server, scenario);
    private readonly bool[]? _seen = CreateTrackingArray(scenario);

    private Process? _process;
    private string _result = "";
    private byte[]? _largeMessage;

    public IPEndPoint Address
    {
        get { return _relay.Address; }
    }

    public UNetClient? Client { get; set; }
    public int Sent { get; private set; }
    public int Received { get; private set; }
    public bool Retried { get; private set; }

    public bool SawDisconnect
    {
        get { return _relay.SawDisconnect; }
    }

    private static bool[]? CreateTrackingArray(ProbeScenario scenario)
    {
        if (scenario.Fragmented || scenario.ExpectCombined)
        {
            return new bool[scenario.MessageCount];
        }

        return null;
    }

    public void Start(string player, string directory)
    {
        if (scenario.QueuePressure)
        {
            // Fill the default 128-entry Unity queue with 500-byte fragments.
            _largeMessage = new byte[64_000];
            new Random(id).NextBytes(_largeMessage.AsSpan(8));
            BitConverter.TryWriteBytes(_largeMessage, id);
        }

        _result = Path.Combine(directory, $"peer{id}.txt");

        var info = new ProcessStartInfo(player)
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            WindowStyle = ProcessWindowStyle.Hidden,
            ArgumentList =
            {
                "-batchmode", "-nographics", "-logFile", _result + ".log",
                "-probe", _result, id.ToString(), scenario.MessageCount.ToString(), Address.Port.ToString()
            }
        };

        if (scenario.Fragmented)
        {
            info.ArgumentList.Add("-fragmented");
        }

        if (scenario.QueuePressure)
        {
            info.ArgumentList.Add("-pressure");
        }

        if (scenario.ExpectCombined)
        {
            info.ArgumentList.Add("-reliable");
        }

        _process = Process.Start(info) ?? throw new InvalidOperationException("Player failed to start.");
    }

    public void Pump()
    {
        if (_process!.HasExited)
        {
            throw new InvalidOperationException($"Player exited. Check {_result} and its log.");
        }

        _relay.Pump();
    }

    public void SendBurst()
    {
        for (var i = 0; i < scenario.BurstSize; i++)
        {
            SendNext();
        }

        // Exercise the full window even on hosts with coarse timer resolution.
        if (_relay.SimulateOutage && Sent < 64)
        {
            SendNext();
        }
    }

    private int OutstandingLimit
    {
        get
        {
            return scenario switch
            {
                { QueuePressure: true } => scenario.MessageCount,
                _ when _relay.SimulateOutage => 64,
                { Fragmented: true } => 1,
                _ => 8
            };
        }
    }

    private void SendNext()
    {
        if (Sent >= scenario.MessageCount || Sent - Received >= OutstandingLimit)
        {
            return;
        }

        _relay.OnSend();

        // Isolate the last message so no later data can signal its loss.
        if (!scenario.QueuePressure &&
            Sent == scenario.MessageCount - 1 &&
            Received != Sent)
        {
            return;
        }

        byte[] payload;
        if (Sent == 0 && _largeMessage != null)
        {
            payload = _largeMessage;
        }
        else
        {
            payload = [.. BitConverter.GetBytes(id), .. BitConverter.GetBytes(Sent)];
        }

        Client!.SendByChannel(payload, 0);
        Sent++;
    }

    public bool AcceptEcho(ReadOnlySpan<byte> data)
    {
        if (data.Length < 8 || BitConverter.ToInt32(data) != id)
        {
            return false;
        }

        // ReliableSequenced requires order. Other channels require uniqueness.
        var index = BitConverter.ToInt32(data[4..]);

        if (index < 0 || index >= Sent)
        {
            return false;
        }

        if (_seen == null)
        {
            if (index != Received)
            {
                return false;
            }
        }
        else if (_seen[index])
        {
            return false;
        }

        if (index == 0 && _largeMessage != null)
        {
            if (!data.SequenceEqual(_largeMessage))
            {
                return false;
            }
        }
        else if (data.Length != 8)
        {
            return false;
        }

        if (_seen != null)
        {
            _seen[index] = true;
        }

        Received++;
        return true;
    }

    public void Verify()
    {
        _relay.Verify();

        var report = File.ReadAllText(_result);
        Console.WriteLine(report.Trim());
        Retried = report.Contains("NoResources retries ") && !report.Contains("NoResources retries 0");

        if (!report.StartsWith($"Received {scenario.MessageCount}, Unity reported lost ") ||
            report.Contains("FAIL"))
        {
            throw new InvalidOperationException($"Invalid Unity report for {this}.");
        }
    }

    public void RequestDisconnect()
    {
        File.WriteAllText(_result + ".disconnect", "");
    }

    public override string ToString()
    {
        return $"Peer {id} sent {Sent}, echoed {Received}, {_relay}";
    }

    public void Dispose()
    {
        if (_process is { HasExited: false })
        {
            _process.Kill();
        }

        _process?.Dispose();
        _relay.Dispose();
    }
}
