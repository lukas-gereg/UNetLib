using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Spectre.Console;
using Spectre.Console.Cli;
using UNetLib.LLAPI;

namespace UNetProxy;

public class ProxyCommand : AsyncCommand<ProxySettings>
{
    private readonly ConcurrentDictionary<IPEndPoint, UdpSession> _sessions = new();

    internal int SessionCount
    {
        get { return _sessions.Count; }
    }

    public override async Task<int> ExecuteAsync(
        CommandContext context,
        ProxySettings settings,
        CancellationToken cancellationToken)
    {
        AnsiConsole.WriteLine("UNetProxy");
        AnsiConsole.WriteLine();

        if (settings.IdleTimeoutSeconds <= 0)
        {
            AnsiConsole.MarkupLine("[red]The idle timeout must be a positive number of seconds.[/]");
            return 1;
        }

        var targetIps = await Dns.GetHostAddressesAsync(
            settings.TargetHost,
            AddressFamily.InterNetwork,
            cancellationToken);

        if (targetIps.Length == 0)
        {
            AnsiConsole.MarkupLine($"[red]Could not resolve host {Markup.Escape(settings.TargetHost)}[/]");
            return 1;
        }

        AnsiConsole.WriteLine("Channels:");

        foreach (var channel in settings.Channels)
        {
            AnsiConsole.WriteLine($" - {channel}");
        }

        var target = new IPEndPoint(targetIps[0], settings.TargetPort);

        using var listener = new UdpClient(settings.ListenPort);
        AnsiConsole.WriteLine($"Listening on port {settings.ListenPort}, forwarding to {target}.");

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        void OnCancel(object? sender, ConsoleCancelEventArgs e)
        {
            e.Cancel = true;
            stop.Cancel();
        }

        Console.CancelKeyPress += OnCancel;

        try
        {
            await RunAsync(listener, target, settings, stop);
        }
        finally
        {
            Console.CancelKeyPress -= OnCancel;
        }

        return 0;
    }

    internal async Task RunAsync(
        UdpClient listener,
        IPEndPoint target,
        ProxySettings settings,
        CancellationTokenSource stop)
    {
        var config = new ConnectionConfig
        {
            IsAcksLong = settings.LongAcks,
            Channels = settings.Channels.ToList()
        };

        var idleMs = settings.IdleTimeoutSeconds * 1000L;
        var sweepInterval = (int)Math.Min(10_000, idleMs / 2);

        try
        {
            while (!stop.IsCancellationRequested)
            {
                // Wake even on a silent network. This loop owns both session
                // creation and removal, so cleanup cannot race a client send.
                using var sweep = CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
                sweep.CancelAfter(sweepInterval);

                await ForwardUntilSweepAsync(listener, target, settings, config, stop, sweep.Token);
                await RemoveIdleSessionsAsync(Environment.TickCount64 - idleMs);
            }
        }
        finally
        {
            foreach (var session in _sessions.Values)
            {
                await session.DisposeAsync();
            }

            _sessions.Clear();
        }
    }

    private async Task ForwardUntilSweepAsync(
        UdpClient listener,
        IPEndPoint target,
        ProxySettings settings,
        ConnectionConfig config,
        CancellationTokenSource stop,
        CancellationToken sweep)
    {
        while (!sweep.IsCancellationRequested)
        {
            try
            {
                var packet = await listener.ReceiveAsync(sweep);
                var source = packet.RemoteEndPoint;

                if (!_sessions.TryGetValue(source, out var session))
                {
                    session = new UdpSession(source, target, listener, config, stop, settings);
                    _sessions[source] = session;
                    AnsiConsole.MarkupLine($"[blue]Created new session for {source}[/]");
                }

                await session.OnPacketReceived(packet.Buffer, fromClient: true);
            }
            catch (OperationCanceledException) when (
                sweep.IsCancellationRequested || stop.IsCancellationRequested)
            {
                break;
            }
            catch (SocketException e)
            {
                AnsiConsole.WriteException(e);
            }
        }
    }

    private async Task RemoveIdleSessionsAsync(long cutoff)
    {
        foreach (var (source, session) in _sessions)
        {
            if (session.LastActivity > cutoff)
            {
                continue;
            }

            _sessions.TryRemove(source, out _);
            await session.DisposeAsync();
        }
    }
}
