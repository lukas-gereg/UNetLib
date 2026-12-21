# Unity 5.5 transport integration test

Run from this directory in PowerShell with .NET 10 and a licensed Unity 5.5.5p1 editor with Windows standalone support. Close other servers using UDP 17777. The test uses loopback proxies. UNetServer binds UDP 17777 on all interfaces and the listener only accepts the two proxy endpoints.

```powershell
.\Build.ps1
dotnet test --project UNetLib.Unity.Tests.csproj
```

Use the -Editor parameter of Build.ps1 to override the Unity.exe path. Rebuild the player after changing Client or clearing bin. The generated Unity project and standalone player live under bin/UnityProject. The solution includes UNetLib.Unity.Tests. Rider and dotnet test discover the TUnit tests under UnityTransportTests. They run serially and skip on non-Windows systems or when the player is missing.

Each run starts two headless Unity players. The handshake test drops the first server ping to one player. Both clients must connect and echo one message each. The runner then asks the first player to disconnect and checks that the server processes its disconnect packet.

`SmallReliableBurst_DecodesUnityCombinedFrames` sends 64 short messages per player on the plain Reliable channel in bursts of up to eight. The proxy delays the first message by 55 ms. Each player must use Unity's combined-message flag. Both ends check that each message arrives exactly once in any order.

`FullUnitySendQueue_RetriesRejectedEchoes` sends a 64,000-byte message followed by 31 small messages per player on ReliableFragmented. The large echo uses 128 fragments. At least one player must encounter `NoResources` and retry on a later frame. The server checks every echo, including the full contents of the large message.

The ReliableSequenced delivery tests send 320 numbered messages per client. Most scenarios submit up to eight messages ahead of the echoes. Both ends check identity, ordering and uniqueness across byte sequence rollover. The runner allows 60 seconds including startup and watches for 1.5 seconds after all echoes arrive. It fails on unexpected disconnect, incorrect delivery, missing reports, or data traffic in the final 600 ms. Per-player logs and reports are under bin/runs.

`FragmentGroupRollover_RetriesLostSecondFragment` sends 256 messages per client on ReliableFragmented. Each eight-byte message uses two four-byte fragments. The test waits for each echo before sending the next message and drops the second fragment of message 256 on its first transmission. Unity must accept the group ID after rollover and return the complete message exactly once.

The response outage test lets one client fall up to 64 messages behind while the proxy drops its data and ACKs to the server for 780 ms. Pings and the second client remain unaffected. The test verifies that the application submits more than 32 messages during the outage, that the server keeps the oldest outstanding message inside the 32-bit ACK mask, and that retries recover all 320 messages per client.

The loss, delay and duplication test counts data datagrams separately per direction and peer. It drops numbers 1, 18, 35 and so on, delays every 23rd by 80 ms to induce reordering, and duplicates every 31st, in that priority order. It also isolates the final server message, drops its first transmission and measures time to retransmission. System and ACK-only packets pass through unchanged. The clean run disables all faults.

Unity reports GetNetworkLostPacketNum after receiving the last message. This connection statistic and the proxy's count of deliberately dropped datagrams in both directions measure different things. Delivery and echo checks determine success. The loopback tests do not exercise NAT or prolonged outages.

To isolate timeout recovery, run `LostFinalMessage_RetriesWithoutLaterTraffic` in Rider. This drops only the first transmission of the final server message for each peer and fails if no retry appears within five seconds.
