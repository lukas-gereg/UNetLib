# UNetLib

An open source reimplementation of the old Unity UNet low (LLAPI) and high (HLAPI) level networking APIs.
Work in progress. Tested with Unity 5.5.1f1 and the [Unity 5.5.5p1 integration tests](UnityIntegration/README.md).

## Connection callbacks

Call `UNetServer.Update()` regularly from one thread. Each call processes up to 512 datagrams. After the first eight, the server yields between datagrams if 16 ms have elapsed. Remaining traffic waits for the next call. Callbacks run synchronously and can exceed this time budget. Calling `Update()` from a receive handler leaves the outer call in charge of delivering the current packet and draining any messages it unlocked.

Call `Accept()` or `Reject()` in `OnConnectionRequest`, or retain the request to decide later. While a decision is pending, the server ignores retries of the current session and sessions it has already superseded at that endpoint. If the callback throws before deciding, the next connect attempt can trigger a fresh callback.

The server waits for `OnClientConnected` to return successfully before acknowledging or delivering incoming data. A failed initialization closes the connection with `WrongOperation`. Reliable packets that arrive early can be retried by the sender. Early unreliable packets are discarded.

The server measures `DisconnectTimeout` (default 2,000 ms) from the last fresh ping, data packet or ACK in the current session. It uses elapsed time, so wall-clock corrections do not change the timeout. Replayed or older packets do not extend it.

On a shared UDP socket, a closed destination port can cause a connection reset or refusal on a subsequent receive. The server continues reading other peers' traffic after these errors.

At the end of each batch the server checks all peers against the same elapsed-time cutoff. Queued packets from an apparently idle peer get a chance to renew its connection. If read-ahead reaches its limit, the server allows for up to one more socket receive buffer of data already waiting. Once it can see the entire queue, it waits only for that peer's packets. Only fresh traffic renews the timeout.

After a handshake succeeds, closing the connection blocks delayed connect requests for the same local port, remote endpoint and session ID for one `DisconnectTimeout` interval. This also applies when closing inside `OnClientConnected` or restarting the same server instance on the same port.

When a different session requests the same endpoint after an apparent timeout, the server checks queued traffic first. A fresh packet cancels the replacement. Only an idle timeout activates a waiting request. Closing the connection from a receive handler cancels the replacement too. If a disconnect callback calls `Update()`, a newer request can supersede the waiting one.

The server assigns connection IDs in sequence across disconnects and restarts of the same instance. IDs wrap from 65,535 to 1 and skip active peers. Zero is reserved for system packets. If all IDs are in use, the server rejects additional connections with `NoResources`. A fresh client session ID on reconnect helps distinguish delayed traffic after ID rollover.

The server logs exceptions from `OnClientDisconnected` and continues processing the other clients.

## Unreliable delivery

Configure the same channels on both peers. Channel IDs occupy one byte. Unity omits the six ACK bytes when all channels are unreliable. Mixed connections include ACKs even on unreliable messages. Reliable channels require the standard 32-bit mask. Long ACK masks are unsupported.

`UnreliableSequenced` uses Unity's 16-bit packet ID to discard older datagrams on that channel. It tracks rollover across all traffic on the connection. Ordering assumes fewer than 32,768 packets between observations or out of order. Messages packed in the same datagram use the channel's 8-bit sequence. Lost unreliable messages are never retried, but the next fresh update can be delivered immediately.

## Reliable delivery

Continue calling `UNetServer.Update()` to process acknowledgements (ACKs) and retries. The first ACK reporting a missing ID can trigger an immediate retry if the timer has yet to resend it and no positive ACK is queued for it. Further retries use `ConnectionConfig.ResendTimeout`, which defaults to 500 ms.

During long receive bursts, the server checks retry timers between datagrams. Before retrying, it looks ahead for queued ACKs without changing delivery order. It stops reading ahead at 512 datagrams or once it has buffered 1 MiB. An ACK beyond that point can still result in an extra retry. With a zero `ResendTimeout`, each unacknowledged message gets at most one retry attempt per `Update()`, even if the socket rejects it.

Reliable channels share a 32-ID transmission window per connection. Later messages wait in order until the oldest outstanding ID is acknowledged. Unreliable messages bypass this window.

For each incoming datagram, the server groups reliable IDs that fit one 32-bit ACK mask. It sends three copies of that mask for loss protection. A gap stays unacknowledged, and a retry outside the current mask gets a separate ACK. A datagram containing 32 consecutive reliable IDs therefore needs only three ACK packets.

Unity can combine small `Reliable` payloads. The server validates every length before applying the datagram's ACKs, then delivers each payload once. A retry of the same reliable ID gets another ACK without repeating callbacks.

On Unity 5.5.5p1, a burst mixing large and small `Reliable` sends sometimes left replies missing from the UDP capture even when `NetworkTransport.Send` returned success. If this affects your game, set `config.MaxCombinedReliableMessageSize = 0;` on the **Unity client's** `UnityEngine.Networking.ConnectionConfig` before constructing `HostTopology`. This disabled combining and recovered all replies in the loopback stress test. The server cannot change this client setting.

Reliable message IDs repeat after 65,536 messages. The server uses packet order to reject ACKs that predate a send and to distinguish delayed payloads from reused IDs. As with sequenced traffic, the 16-bit packet counter cannot reliably distinguish datagrams delayed by 32,768 packets or more.

## Outgoing packet size

Set `ConnectionConfig.PacketSize` to match Unity before starting the server. The default is 1,500 bytes including transport and channel headers. This leaves 1,483 bytes for a raw `Reliable` payload or 1,482 for `ReliableSequenced`. HLAPI messages use another four bytes for the size and type.

Use `ReliableFragmented` for larger messages. Match `FragmentSize` on both peers and allow 20 bytes of headers per fragment. UNetLib limits outgoing messages to 128 fragments because larger groups crashed the Unity 5.5 player in testing. With the default 500-byte fragments, the maximum payload is 64,000 bytes. An oversized send throws `SocketException` with `SocketError.MessageSize` before it takes a reliable ID or enters the queue.

On the Unity client, a 64,000-byte send can fill the default 128-entry queue. If `NetworkTransport.Send` returns `false` with `NetworkError.NoResources`, retain that payload and retry it on a later frame. Reuse its buffer only after Unity accepts it or you abandon the send. Once Unity accepts a message, the transport handles retransmission. See [the Unity player's TryEcho and Update methods](UnityIntegration/Client/Probe.cs) for a single-buffer example.

## Buffer limits

Set these `ConnectionConfig` limits before starting the server. Each peer has separate send and receive budgets.

| Retained data | Count limit | Payload limit |
| --- | --- | --- |
| Waiting and deferred sends | `MaxQueuedMessages` (4,096) | `MaxQueuedBytes` (16 MiB) |
| Out-of-order messages and fragments awaiting assembly | `MaxBufferedReceiveMessages` (4,096) | `MaxBufferedReceiveBytes` (16 MiB) |

An outgoing multi-fragment message reserves space for the whole payload before sending its first fragment. The send limits exclude packets already in the transmission window. Unity 5.5 expects fragment group IDs to cycle from 1 through 255 on each `ReliableFragmented` channel. The ID advances only after the socket accepts the last fragment.

If a new send exceeds either limit, the call throws `SocketException` with `SocketError.NoBufferSpaceAvailable`. Previously accepted messages stay queued. Slow down the producer and retry the rejected message after the queue drains.

If the socket rejects the first fragment during an immediate send, the exception reaches the caller. Once any fragment has been sent, the library keeps the message at the front of the queue and retries the unsent fragment on the next `Update()`. This includes `MessageSize` errors. Do not resubmit a partially sent message. Duplicate ACKs and additional timer checks cannot repeat a failed queued send within the same update. `ResendTimeout` governs retransmissions after the socket accepts a datagram.

Two consecutive `MessageSize` rejections of the same datagram close the connection with Unity's `MessageToLong` reason. This also applies to retransmissions of unacknowledged messages. Before risking a second rejection on a retransmission, the server checks again for a queued ACK, allowing up to one socket receive buffer beyond read-ahead. A successful send clears that datagram's previous size error.

In-order messages can still be delivered when the receive budget is full. Reassembly counts each retained fragment. Allow space for the largest complete message and any other messages that can be in flight at the same time. When a later message starts on the same channel, the receiver releases older fragments if the remaining gaps in reliable IDs cannot hold the missing pieces. If another frame requires more storage than the budget allows, the server closes that peer with `NoResources` before acknowledging the excess frame.

## UNetProxy

The proxy keeps a forwarding socket for each client endpoint. A temporary UDP port refusal during a server restart leaves the socket listening for replies. Traffic in either direction resets the proxy's idle timer. By default, the proxy closes idle sockets after 60 seconds at the next cleanup check. Checks run at half the timeout interval or every 10 seconds, whichever is shorter. Use `--idle-timeout <SECONDS>` to set a positive whole number of seconds. This setting is independent of the server's `DisconnectTimeout`.

The proxy logs every transport frame in a packed datagram. It decodes HLAPI messages in complete frames, including single-fragment messages. For messages split over multiple fragments it logs the group, zero-based fragment index, fragment count and payload size. It forwards the original bytes without reassembling or modifying them.

## Unity 5.5 serialization

Unity 5.5 uses HLAPI message ID 17 for `MsgType.Fragment` and 18 for `MsgType.PeerClientAuthority`. Rebuild applications that used the previous `PeerClientAuthority` value of 17 because C# embeds constants in the compiled application.

The original UNetLib serializers use UTF-8 for individual characters. The default `Write(Color)` stores RGBA components as floats from 0 to 255. `ReadColor()` truncates each float to an integer. When exchanging colors with Unity, agree on the format at both ends. `Write(color, asByte: true)` and `ReadColor32()` use four bytes.

Pass an exact-length array to `WriteBytesAndSize`. For a positive count the writer prefixes the count and writes the entire array. Extra bytes will shift the next field. Keep the count within the 16-bit length limit.

`LLNetworkReader.ReadEnum<T>()` requires a byte-backed enum. For `QosType`, read a byte and cast it to `QosType`.
