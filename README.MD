# UNetLib

An open source reimplementation of the old Unity UNet low (LLAPI) and high (HLAPI) level networking APIs.
Work in progress and only tested with Unity 5.5.1f1.

## UNetProxy

The proxy keeps a forwarding socket for each client endpoint. A temporary UDP port refusal during a server restart leaves the socket listening for replies. Traffic in either direction resets the proxy's idle timer. By default, the proxy closes idle sockets after 60 seconds at the next cleanup check. Checks run at half the timeout interval or every 10 seconds, whichever is shorter. Use `--idle-timeout <SECONDS>` to set a positive whole number of seconds. This setting is independent of the server's `DisconnectTimeout`.

The proxy logs every transport frame in a packed datagram. It decodes HLAPI messages in complete frames, including single-fragment messages. For messages split over multiple fragments it logs the group, zero-based fragment index, fragment count and payload size. It forwards the original bytes without reassembling or modifying them.

## Unity 5.5 serialization

Unity 5.5 uses HLAPI message ID 17 for `MsgType.Fragment` and 18 for `MsgType.PeerClientAuthority`. Rebuild applications that used the previous `PeerClientAuthority` value of 17 because C# embeds constants in the compiled application.

The original UNetLib serializers use UTF-8 for individual characters. The default `Write(Color)` stores RGBA components as floats from 0 to 255. `ReadColor()` truncates each float to an integer. When exchanging colors with Unity, agree on the format at both ends. `Write(color, asByte: true)` and `ReadColor32()` use four bytes.

Pass an exact-length array to `WriteBytesAndSize`. For a positive count the writer prefixes the count and writes the entire array. Extra bytes will shift the next field. Keep the count within the 16-bit length limit.

`LLNetworkReader.ReadEnum<T>()` requires a byte-backed enum. For `QosType`, read a byte and cast it to `QosType`.
