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

        if (pressure)
        {
            buffer = new byte[64000];
        }
        else
        {
            buffer = new byte[2048];
        }

        if (reliable || fragmented)
        {
            seen = new bool[count];
        }

        if (fragmented)
        {
            if (pressure)
            {
                config.FragmentSize = 500;
            }
            else
            {
                config.FragmentSize = 4;
            }

            config.AddChannel(QosType.ReliableFragmented);
        }
        else if (reliable)
        {
            config.AddChannel(QosType.Reliable);
        }
        else
        {
            config.AddChannel(QosType.ReliableSequenced);
        }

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

    bool IsExpectedPayload(int size, out int index)
    {
        index = -1;
        if (size < 8 || BitConverter.ToInt32(buffer, 0) != identity)
        {
            return false;
        }

        index = BitConverter.ToInt32(buffer, 4);
        if (index < 0 || index >= count)
        {
            return false;
        }

        int expectedSize = 8;
        if (pressure && index == 0)
        {
            expectedSize = 64000;
        }

        if (size != expectedSize)
        {
            return false;
        }

        if (seen == null)
        {
            return index == received;
        }

        return !seen[index];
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

            int index;
            if (h != host || c != connection || channel != 0 || !IsExpectedPayload(size, out index))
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
