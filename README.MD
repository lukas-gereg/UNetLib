# UNetLib

An open source reimplementation of the old Unity UNet low (LLAPI) and high (HLAPI) level networking APIs.
Work in progress and only tested with Unity 5.5.1f1.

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

## UNetProxy

The proxy keeps a forwarding socket for each client endpoint. A temporary UDP port refusal during a server restart leaves the socket listening for replies. Traffic in either direction resets the proxy's idle timer. By default, the proxy closes idle sockets after 60 seconds at the next cleanup check. Checks run at half the timeout interval or every 10 seconds, whichever is shorter. Use `--idle-timeout <SECONDS>` to set a positive whole number of seconds. This setting is independent of the server's `DisconnectTimeout`.

The proxy logs every transport frame in a packed datagram. It decodes HLAPI messages in complete frames, including single-fragment messages. For messages split over multiple fragments it logs the group, zero-based fragment index, fragment count and payload size. It forwards the original bytes without reassembling or modifying them.

## Unity 5.5 serialization

Unity 5.5 uses HLAPI message ID 17 for `MsgType.Fragment` and 18 for `MsgType.PeerClientAuthority`. Rebuild applications that used the previous `PeerClientAuthority` value of 17 because C# embeds constants in the compiled application.

The original UNetLib serializers use UTF-8 for individual characters. The default `Write(Color)` stores RGBA components as floats from 0 to 255. `ReadColor()` truncates each float to an integer. When exchanging colors with Unity, agree on the format at both ends. `Write(color, asByte: true)` and `ReadColor32()` use four bytes.

Pass an exact-length array to `WriteBytesAndSize`. For a positive count the writer prefixes the count and writes the entire array. Extra bytes will shift the next field. Keep the count within the 16-bit length limit.

`LLNetworkReader.ReadEnum<T>()` requires a byte-backed enum. For `QosType`, read a byte and cast it to `QosType`.
