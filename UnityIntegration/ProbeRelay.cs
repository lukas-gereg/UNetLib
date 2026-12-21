using System.Net;
using System.Net.Sockets;
using UNetLib.LLAPI.Packet;

namespace UNetLib.Unity.Tests;

internal sealed class ProbeRelay(int id, IPEndPoint server, ProbeScenario scenario) : IDisposable
{
    private const int HeaderSize = 12;
    private const int WindowSize = 32;
    private const int SequencedPacketSize = HeaderSize + 6 + 8;
    private const int FragmentPacketSize = HeaderSize + 8 + 4;

    private readonly UdpClient _socket = new(new IPEndPoint(IPAddress.Loopback, 0));
    private readonly Queue<(long Due, byte[] Data, IPEndPoint To)> _delayed = new();
    private readonly int[] _packets = new int[2];
    private IPEndPoint? _unity;
    private ushort? _unitySession;

    private int _dropped;
    private int _held;
    private int _duplicated;

    private long _lastData;
    private bool _sawCombined;
    private bool _droppedHandshake;

    private long? _finalDrop;
    private long? _finalRetryMs;

    private long? _outageStart;
    private int _firstMessageAttempts;
    private int _submittedDuringOutage;

    // In the outage and handshake cases the second player is the unaffected control.
    public bool SimulateOutage => id == 1 && scenario.Condition == NetworkCondition.DropResponses;
    private bool DropHandshake => id == 1 && scenario.Condition == NetworkCondition.DropHandshake;
    private bool InOutage => _outageStart.HasValue && Environment.TickCount64 - _outageStart.Value < 780;
    private bool DropFinal =>
        scenario.Condition is NetworkCondition.DropFinalMessage or NetworkCondition.ScheduledFaults;

    public IPEndPoint Address => (IPEndPoint)_socket.Client.LocalEndPoint!;
    public bool SawDisconnect { get; private set; }

    public void OnSend()
    {
        if (!SimulateOutage)
        {
            return;
        }

        _outageStart ??= Environment.TickCount64;

        if (InOutage)
        {
            _submittedDuringOutage++;
        }
    }

    public void Pump()
    {
        if (scenario.Condition == NetworkCondition.DropFinalMessage &&
            _finalDrop.HasValue &&
            !_finalRetryMs.HasValue &&
            Environment.TickCount64 - _finalDrop.Value > 5000)
        {
            throw new TimeoutException($"No retransmission within five seconds for peer {id}.");
        }

        while (_delayed.TryPeek(out var item) &&
               item.Due <= Environment.TickCount64)
        {
            _delayed.Dequeue();
            _socket.Send(item.Data, item.To);
        }

        while (_socket.Available > 0)
        {
            IPEndPoint from = new(IPAddress.Any, 0);
            var data = _socket.Receive(ref from);
            var outbound = from.Equals(server);

            if (!outbound)
            {
                _unity ??= from;

                if (!from.Equals(_unity))
                {
                    continue;
                }
            }

            Forward(data, outbound ? _unity! : server, outbound);
        }
    }

    private void Forward(byte[] data, IPEndPoint destination, bool outbound)
    {
        var fault = SelectFault(data, outbound);

        switch (fault)
        {
            case Fault.Drop:
                _dropped++;
                return;

            case Fault.Delay:
                _held++;
                var delay = scenario.ExpectCombined ? 55 : 80;
                _delayed.Enqueue((_lastData + delay, data, destination));
                return;

            case Fault.Duplicate:
                _duplicated++;
                _socket.Send(data, destination);
                break;
        }

        _socket.Send(data, destination);
    }

    private Fault SelectFault(byte[] data, bool outbound)
    {
        if (data.Length < HeaderSize)
        {
            return Fault.None;
        }

        if (data[0] == 0 && data[1] == 0)
        {
            return InspectSystemPacket(data, outbound);
        }

        if (!outbound && BitConverter.ToUInt16(data, 4) != _unitySession)
        {
            throw new InvalidDataException($"Unity data session differs from connect session {_unitySession}.");
        }

        if (SimulateOutage)
        {
            if (!outbound && InOutage)
            {
                return Fault.Drop;
            }

            if (outbound && data.Length == SequencedPacketSize)
            {
                CheckWindow(BitConverter.ToInt32(data, 22));
            }
        }

        // ACK-only packets participate in an outage but never in individual data faults.
        if (data.Length == HeaderSize)
        {
            return Fault.None;
        }

        if (!outbound &&
            data.Length >= 15 &&
            (data[13] & 0x80) != 0)
        {
            _sawCombined = true;
        }

        _lastData = Environment.TickCount64;

        var number = ++_packets[outbound ? 0 : 1];

        // Plain Reliable permits later messages to overtake the first one.
        if (scenario.ExpectCombined &&
            outbound &&
            number == 1)
        {
            return Fault.Delay;
        }

        if (DropFinal &&
            outbound &&
            IsFinalMessage(data))
        {
            return TrackFinalRetry();
        }

        return scenario.Condition == NetworkCondition.ScheduledFaults
            ? FaultSchedule.ForPacket(number)
            : Fault.None;
    }

    private Fault InspectSystemPacket(byte[] data, bool outbound)
    {
        var request = (SystemPacket.SystemRequestType)data[2];

        if (!outbound)
        {
            if (request == SystemPacket.SystemRequestType.ConnectRequest)
            {
                _unitySession = BitConverter.ToUInt16(data, 5);
            }

            if (request == SystemPacket.SystemRequestType.Disconnect)
            {
                SawDisconnect = true;
            }
        }

        if (DropHandshake &&
            outbound &&
            request == SystemPacket.SystemRequestType.Ping &&
            !_droppedHandshake)
        {
            _droppedHandshake = true;
            return Fault.Drop;
        }

        return Fault.None;
    }

    private void CheckWindow(int index)
    {
        if (index == 0)
        {
            _firstMessageAttempts++;
        }

        if (InOutage && index >= WindowSize)
        {
            throw new InvalidOperationException("Reliable packet escaped the 32-bit ACK window.");
        }
    }

    private bool IsFinalMessage(byte[] data)
    {
        // The last four bytes carry the sequence in both the full message and its second fragment.
        var carriesSequence = scenario.Fragmented
            ? data.Length == FragmentPacketSize && data[18] == 1
            : data.Length == SequencedPacketSize;

        return carriesSequence && BitConverter.ToInt32(data, data.Length - 4) == scenario.MessageCount - 1;
    }

    private Fault TrackFinalRetry()
    {
        if (!_finalDrop.HasValue)
        {
            _finalDrop = _lastData;
            return Fault.Drop;
        }

        _finalRetryMs ??= _lastData - _finalDrop.Value;

        return Fault.None;
    }

    public void Verify()
    {
        if (DropHandshake && !_droppedHandshake)
        {
            throw new InvalidOperationException("No handshake response dropped.");
        }

        if (scenario.ExpectCombined && (!_sawCombined || _held == 0))
        {
            throw new InvalidOperationException($"Missing combined frames or first-message delay for peer {id}.");
        }

        if (SimulateOutage &&
            (_dropped == 0 || _submittedDuringOutage <= WindowSize || _firstMessageAttempts < 2))
        {
            throw new InvalidOperationException($"Outage did not exercise the ACK window and retries for peer {id}.");
        }

        if (DropFinal && !_finalRetryMs.HasValue)
        {
            throw new InvalidOperationException($"Missing final retry for peer {id}.");
        }

        if (scenario.Condition == NetworkCondition.ScheduledFaults &&
            (_held == 0 || _duplicated == 0))
        {
            throw new InvalidOperationException($"Missing delay or duplication for peer {id}.");
        }

        if (Environment.TickCount64 - _lastData < 600)
        {
            throw new InvalidOperationException($"Traffic continued after all echoes for peer {id}.");
        }
    }

    public override string ToString()
    {
        var counts = $"dropped {_dropped}, delayed {_held}, duplicated {_duplicated}";

        if (!DropFinal)
        {
            return counts;
        }

        return counts + (_finalRetryMs.HasValue ? $", final retry {_finalRetryMs} ms" : ", no final retry");
    }

    public void Dispose() => _socket.Dispose();
}
