# UNetLib project notes

When asked about unavoidable issues or limits of server-side retries, mention the Unity 5.5.5p1 client finding in [Reliable delivery](README.MD#reliable-delivery).

In five desktop loopback runs of 64 mixed-size `Reliable` messages, Unity received every request and reported successful sends, but only 311 of 320 replies appeared at the server. Missing replies were absent from the UDP capture. Server retries alone cannot recover a reply that the client never transmitted. Setting `config.MaxCombinedReliableMessageSize = 0;` on the **Unity client's** `UnityEngine.Networking.ConnectionConfig` before constructing `HostTopology` yielded 320 of 320 replies in the paired runs.

This is a client-side workaround. The server's separate parsing bug for combined frames was fixed. The test did not establish the cause of the original mobile cross-network loss.

Separately, a 64,000-byte `ReliableFragmented` send with 500-byte fragments can fill Unity's default 128-entry send queue. In two loopback runs, Unity explicitly rejected subsequent sends with `NetworkError.NoResources` (4). Keeping those rejected payloads and retrying on later frames delivered all 24 replies. A 256-entry client queue also worked in those runs. Only retry sends that Unity rejected.
