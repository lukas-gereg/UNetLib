using System.Net;
using System.Net.Sockets;

namespace UNetLib;

internal readonly record struct Datagram(byte[] Buffer, IPEndPoint Peer)
{
    // Empty UDP datagrams must also advance the receive cursor.
    public int Size
    {
        get { return Math.Max(1, Buffer.Length); }
    }
}

// The socket lock protects both the socket and this FIFO. Read-ahead can
// inspect ACKs and activity without consuming or reordering a datagram.
internal sealed class DatagramInbox
{
    internal const int Capacity = 512;
    private const int MaxBufferedBytes = 1024 * 1024;

    private readonly Queue<Datagram> _backlog = new();
    private int _bufferedBytes;

    public long DequeuedBytes { get; private set; }

    public long LastPosition
    {
        get { return DequeuedBytes + _bufferedBytes; }
    }

    public bool CanBuffer
    {
        get { return _backlog.Count < Capacity && _bufferedBytes < MaxBufferedBytes; }
    }

    public void Clear()
    {
        _backlog.Clear();
        _bufferedBytes = 0;
        DequeuedBytes = 0;
    }

    public Datagram? Dequeue(UdpClient? socket)
    {
        if (_backlog.TryDequeue(out var queued))
        {
            _bufferedBytes -= queued.Size;
            DequeuedBytes += queued.Size;
            return queued;
        }

        if (ReadDatagram(socket) is not { } packet)
        {
            return null;
        }

        DequeuedBytes += packet.Size;
        return packet;
    }

    public Datagram? BufferNext(UdpClient? socket)
    {
        if (ReadDatagram(socket) is not { } packet)
        {
            return null;
        }

        _backlog.Enqueue(packet);
        _bufferedBytes += packet.Size;
        return packet;
    }

    // On Linux Available is zero when the next UDP
    // datagram is empty, but it must still be consumed to reach later packets.
    private static Datagram? ReadDatagram(UdpClient? socket)
    {
        try
        {
            while (socket != null && socket.Client.Poll(0, SelectMode.SelectRead))
            {
                try
                {
                    IPEndPoint? peer = null;
                    var buffer = socket.Receive(ref peer);
                    return new Datagram(buffer, peer!);
                }
                catch (SocketException ex) when (
                    ex.SocketErrorCode is SocketError.ConnectionReset or SocketError.ConnectionRefused)
                {
                    // A previous UDP send reached a closed port. Poll again
                    // before declaring the shared socket empty and expiring peers.
                }
            }
        }
        catch (SocketException ex)
        {
            Console.WriteLine($"Error receiving data: {ex}");
        }

        return null;
    }
}
