using System;
using System.IO;
using UnityEngine;
using UnityEngine.Networking;

public class Probe : MonoBehaviour
{
    byte[] buffer;
    bool[] seen;
    int host, connection, received, count, identity, pendingSize, retries;
    string result;
    bool stopped, pressure;

    void Start()
    {
        Application.runInBackground = true;
        Application.targetFrameRate = 100;

        string[] args = Environment.GetCommandLineArgs();
        int i = Array.IndexOf(args, "-probe");

        result = args[i + 1];
        identity = int.Parse(args[i + 2]);
        count = int.Parse(args[i + 3]);

        NetworkTransport.Init();

        var config = new ConnectionConfig();

        bool fragmented = Array.IndexOf(args, "-fragmented") >= 0;
        pressure = Array.IndexOf(args, "-pressure") >= 0;
        bool reliable = Array.IndexOf(args, "-reliable") >= 0;

        buffer = new byte[pressure ? 64000 : 2048];

        if (reliable || fragmented)
        {
            seen = new bool[count];
        }

        if (fragmented)
        {
            config.FragmentSize = (ushort)(pressure ? 500 : 4);
        }

        config.AddChannel(fragmented
            ? QosType.ReliableFragmented
            : reliable
                ? QosType.Reliable
                : QosType.ReliableSequenced);

        host = NetworkTransport.AddHost(new HostTopology(config, 1), 0);

        byte error;
        connection = NetworkTransport.Connect(host, "127.0.0.1", int.Parse(args[i + 4]), 0, out error);

        if (error != 0)
        {
            Fail("Connect " + error);
        }
    }

    void Fail(string reason)
    {
        stopped = true;

        File.AppendAllText(result, "FAIL " + reason + " after " + received + "\n");
        Application.Quit();
    }

    // Keep the receive buffer intact until Unity accepts this echo. Never
    // resubmit an accepted send, even when its transport ACK is still pending.
    bool TryEcho()
    {
        byte error;
        bool sent = NetworkTransport.Send(host, connection, 0, buffer, pendingSize, out error);

        if (!sent && error == (byte)NetworkError.NoResources)
        {
            retries++;
            return false;
        }

        if (!sent || error != 0)
        {
            Fail("Send " + error);
            return false;
        }

        pendingSize = 0;

        if (++received == count)
        {
            int lost = NetworkTransport.GetNetworkLostPacketNum(host, connection, out error);

            if (error != 0)
            {
                Fail("Loss counter " + error);
            }
            else
            {
                File.AppendAllText(result,
                    "Received " + received +
                    ", Unity reported lost " + lost +
                    ", NoResources retries " + retries + "\n");
            }
        }

        return !stopped;
    }

    void Update()
    {
        if (stopped || (pendingSize != 0 && !TryEcho()))
        {
            return;
        }

        if (received == count && File.Exists(result + ".disconnect"))
        {
            stopped = true;

            byte disconnectError;
            NetworkTransport.Disconnect(host, connection, out disconnectError);

            if (disconnectError != 0)
            {
                Fail("Disconnect " + disconnectError);
            }

            return;
        }

        while (!stopped)
        {
            int h, c, channel, size;
            byte error;

            var kind = NetworkTransport.Receive(
                out h, out c, out channel,
                buffer, buffer.Length,
                out size, out error);

            if (error != 0 || kind == NetworkEventType.DisconnectEvent)
            {
                Fail("Receive " + kind + " " + error);
                return;
            }

            if (kind == NetworkEventType.Nothing)
            {
                return;
            }

            if (kind != NetworkEventType.DataEvent)
            {
                continue;
            }

            int index = size >= 8 ? BitConverter.ToInt32(buffer, 4) : -1;

            if (h != host ||
                c != connection ||
                channel != 0 ||
                index < 0 ||
                index >= count ||
                size != (pressure && index == 0 ? 64000 : 8) ||
                BitConverter.ToInt32(buffer, 0) != identity ||
                (seen == null ? index != received : seen[index]))
            {
                Fail("Unexpected payload or order");
                return;
            }

            if (seen != null)
            {
                seen[index] = true;
            }

            pendingSize = size;

            if (!TryEcho())
            {
                return;
            }
        }
    }
}
