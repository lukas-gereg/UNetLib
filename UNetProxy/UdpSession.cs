using System.Net;
using System.Net.Sockets;
using Spectre.Console;
using UNetLib.LLAPI;

namespace UNetProxy;

public sealed class UdpSession : IDisposable, IAsyncDisposable
{
    private readonly IPEndPoint _clientEndPoint;
    private readonly IPEndPoint _targetEndPoint;
    private readonly UdpClient _clientListener;
    private readonly UdpClient _forwardingClient;

    private readonly CancellationTokenSource _cts;
    private readonly CancellationToken _token;
    private readonly PacketLogger _logger;
    private readonly Task _receiveLoop;

    private long _lastActivity = Environment.TickCount64;
    private int _disposed;

    internal long LastActivity
    {
        get { return Volatile.Read(ref _lastActivity); }
    }

    public UdpSession(
        IPEndPoint clientEndPoint,
        IPEndPoint targetEndPoint,
        UdpClient clientListener,
        ConnectionConfig connectionConfig,
        CancellationTokenSource parentCts,
        ProxySettings settings)
    {
        _clientEndPoint = clientEndPoint;
        _targetEndPoint = targetEndPoint;
        _clientListener = clientListener;

        _logger = new PacketLogger(AnsiConsole.Console, connectionConfig, settings);
        _forwardingClient = new UdpClient();

        try
        {
            _forwardingClient.Connect(targetEndPoint);
        }
        catch
        {
            _forwardingClient.Dispose();
            throw;
        }

        _cts = CancellationTokenSource.CreateLinkedTokenSource(parentCts.Token);
        _token = _cts.Token;
        _receiveLoop = ReceiveLoopAsync();
    }

    private async Task ReceiveLoopAsync()
    {
        try
        {
            while (!_token.IsCancellationRequested)
            {
                try
                {
                    var result = await _forwardingClient.ReceiveAsync(_token);
                    await OnPacketReceived(result.Buffer, fromClient: false);
                }
                catch (SocketException e) when (
                    e.SocketErrorCode is SocketError.ConnectionReset or SocketError.ConnectionRefused)
                {
                    // A previous datagram reached a closed UDP port. Keep the
                    // same socket listening for replies when the target returns.
                }
                catch (SocketException e)
                {
                    AnsiConsole.WriteException(e);
                    await Task.Delay(100, _token);
                }
            }
        }
        catch (OperationCanceledException) when (_token.IsCancellationRequested) { }
        catch (ObjectDisposedException) when (_token.IsCancellationRequested) { }
    }

    public async Task OnPacketReceived(byte[] buffer, bool fromClient)
    {
        _token.ThrowIfCancellationRequested();
        Volatile.Write(ref _lastActivity, Environment.TickCount64);
        LogPacket(buffer, fromClient);

        if (fromClient)
        {
            await _forwardingClient.SendAsync(buffer, _token);
        }
        else
        {
            await _clientListener.SendAsync(buffer, _clientEndPoint, _token);
        }
    }

    private void LogPacket(byte[] buffer, bool fromClient)
    {
        try
        {
            var from = _clientEndPoint;
            var to = _targetEndPoint;
            if (!fromClient)
            {
                (from, to) = (to, from);
            }

            lock (_logger)
            {
                _logger.Write(buffer, from, to, fromClient);
            }
        }
        catch (Exception e)
        {
            // Diagnostics must never prevent forwarding the original datagram.
            AnsiConsole.WriteException(e);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _cts.Cancel();
        _forwardingClient.Dispose();
        _cts.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        Dispose();
        await _receiveLoop;
    }
}
