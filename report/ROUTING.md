# mixrpc — routing measurement report

Generated 2027-01-01T21:05:27.356Z from `report/samples.jsonl` by `bin/route_report.mjs`.
Every number below is measured, not estimated. Reproduce: `node bin/route_probe.mjs >> report/samples.jsonl` (one line = one fresh mixnet session), then `node bin/route_report.mjs`.

## Headline

| | |
|---|---|
| Independent mixnet sessions | **48** ok / 52 attempted |
| Requests sent through the mixnet | **910** ok / 912 (99.8%) |
| Flow types covered | **9** (BSC JSON-RPC reads ×3, opBNB L2 read, BSC-testnet signed-transaction broadcast, BNB Greenfield storage-chain read, plain HTTPS GET, DNS, WebSocket subscription) |
| Distinct exit IPs observed | **45** in **23** countries |
| Sessions where exit IP == real IP | **0** |
| Direct (clearnet) connects by app traffic after tunnel armed | **0** — leaks: **0** |
| Tunnel setup time | median 7227 ms, p90 8804 ms |

Real origin: 104.129.181.135 (Canada). The BSC RPC node and every other destination only ever saw the exit IPs below.

## Outbound flow inventory (mixnet vs clearnet)

Every outbound connection the service makes, where it goes, and why. Live copy: `GET /status` → `guard.clearnetHosts` (every host the process ever opened a direct socket to) `guard.clearnetAfterArm` (app-level direct connects after the tunnel is armed — must stay empty), `guard.nymInfraAfterArm` (Nym topology refresh / entry-gateway reconnects, the exceptions listed below) and `guard.selfTestAfterArm` (the deliberate `/leaktest` request).

| Flow | Destination | Route | When | Why / exception |
|---|---|---|---|---|
| BSC JSON-RPC (`POST /rpc`, all methods) | BSC RPC node | **mixnet** | every request | the product; there is no clearnet fallback — if the tunnel is down the request fails (fail-closed) |
| opBNB / BSC testnet / opBNB testnet JSON-RPC (`POST /rpc?chain=opbnb|bsc-testnet|opbnb-testnet`) | that chain's RPC node | **mixnet** | every request | same tunnel, same fail-closed rule; `eth_sendRawTransaction` (signed-transaction broadcast) is enabled on the testnets, refused on mainnets unless the operator sets `MIXRPC_MAINNET_WRITES=1` |
| BNB Greenfield reads (`GET /greenfield/...`) | `greenfield-chain.bnbchain.org` | **mixnet** | on demand | bucket / object metadata, storage-provider list, chain head; no clearnet fallback |
| BSC live block stream (`GET /heads`, `/heads/stream`) | BSC WebSocket node (`wss://bsc-rpc.publicnode.com`) | **mixnet** | on demand | wss upgrade + `eth_subscribe` + every pushed frame ride the tunnel (`MixWebSocket`); no clearnet fallback |
| Exit-IP / geo echo | ipwho.is and fallbacks | **mixnet** | at tunnel start | shows what address destinations see |
| DNS for all of the above | resolver at the exit | **mixnet** | per new host | local resolver never sees the chain endpoint name |
| Nym topology / API | `validator.nymtech.net` | clearnet — *exception* | startup + periodic refresh | the Nym client has to learn the mix node list before it can build routes; carries no app data |
| Entry gateway WebSocket | the assigned Nym entry gateway (e.g. `node-07.privacymeow.fyi`) | clearnet — *exception* | whole session | this **is** the mixnet's first hop: Sphinx-encrypted packets + cover traffic; the gateway sees our IP but not destination or content |
| Real-IP baseline | ipwho.is | clearnet — *exception* | once, **before** the tunnel is armed | gives the "direct" side of the source-IP comparison; no wallet/RPC data |
| Leak self-test (`GET /leaktest`) | example.com | clearnet — *deliberate* | only on demand | proves the guard catches a bypass; tagged as test, not counted as app leak |
| Direct latency baseline (probe only, `bin/route_probe.mjs`) | BSC RPC node, IP echo | clearnet — *measurement* | probe runs only, before tunnel | gives the "direct" latency column below; the service itself never does this |

Source-IP comparison via the echo service: direct = 104.129.181.135 (Canada); through the mixnet = the exit IPs listed below; the two were equal in 0 sessions.

## Flow coverage and latency

Latency in ms. *direct* = same request over clearnet from the same machine, measured in the same process just before the tunnel comes up. *cold* = first request of that flow in a session (includes TCP+TLS handshake through the mixnet). *warm* = subsequent requests.

| Flow | n | success | direct median | mix cold median | mix warm median | mix warm p90 |
|---|---|---|---|---|---|---|
| BSC `eth_blockNumber` (HTTPS POST) | 144 | 100.0% | 347 | 6202 | 690 | 951 |
| BSC `eth_call` CAKE.totalSupply (HTTPS POST) | 144 | 100.0% | 73 | 772 | 721 | 1082 |
| BSC `eth_getBalance` (HTTPS POST) | 144 | 100.0% | 72 | 711 | 680 | 1078 |
| opBNB (L2, chain 204) `eth_blockNumber` (HTTPS POST) | 54 | 100.0% | 287 | 6324 | 746 | 950 |
| BSC testnet (chain 97) `eth_sendRawTransaction`, signed tx (HTTPS POST) | 54 | 100.0% | 364 | 6681 | 834 | 1242 |
| BNB Greenfield latest block (HTTPS GET, REST) | 54 | 100.0% | 297 | 6745 | 1002 | 1903 |
| HTTPS GET (exit-IP echo) | 144 | 100.0% | 81 | 6191 | 821 | 1569 |
| DNS resolution inside the mixnet | 144 | 98.6% | - | - | 2858 | 5719 |
| BSC `eth_subscribe(newHeads)` (WebSocket, wss) — time to first block | 30 | 100.0% | 566 | 6637 | - | - |

opBNB, BSC-testnet broadcast and Greenfield were added to the probe on 2026-12-30, hence their smaller n. The broadcast flow sends a real, correctly signed legacy transaction from a fresh throwaway key that holds no tBNB: the testnet node decodes and validates it and answers `insufficient funds` — "success" here means that round trip completed through the mixnet (HTTP 200 + JSON-RPC reply), i.e. the write path works without the node ever seeing our IP. Funded transactions that are actually mined are shown in the live demo.

WebSocket: a long-lived `wss://` subscription to BSC `newHeads` opened through the mixnet in 30 sessions (added to the probe later than the other flows, hence the smaller n). Median time to open (TCP+TLS+upgrade through the mixnet): 5162 ms vs 233 ms direct. Once open, 151 block headers were pushed with a median gap of 439 ms between consecutive headers — i.e. the stream keeps pace with BSC block production.

DNS: names are resolved inside the tunnel (`mixDNS`), so the local resolver never learns which chain endpoint is being queried. Cached answers (<5 ms) are excluded from the warm figures.

## Exit distribution

Each session builds a new client identity and the network assigns an exit gateway; we do not pin one.

```
Netherlands      ████████████████████ 9
Belgium          ███████ 3
France           ███████ 3
Germany          ███████ 3
Finland          ███████ 3
Czechia          ███████ 3
Singapore        ████ 2
Hungary          ████ 2
United Kingdom   ████ 2
Canada           ████ 2
Indonesia        ████ 2
Italy            ████ 2
United States    ████ 2
Taiwan           ██ 1
India            ██ 1
Brazil           ██ 1
Iceland          ██ 1
South Korea      ██ 1
Poland           ██ 1
Serbia           ██ 1
Latvia           ██ 1
South Africa     ██ 1
Spain            ██ 1
```

| # | time (UTC) | exit IP | exit country | setup ms | reqs ok | leaks |
|---|---|---|---|---|---|---|
| 1 | 12:05:19 | 128.127.180.247 | Belgium | 7352 | 15/15 | 0 |
| 2 | 12:05:56 | 103.82.101.73 | France | 6724 | 15/15 | 0 |
| 3 | 12:06:50 | 38.247.64.27 | Singapore | 5617 | 15/15 | 0 |
| 4 | 12:07:45 | 103.106.230.58 | Taiwan | 5672 | 15/15 | 0 |
| 5 | 12:08:32 | 37.221.209.28 | Hungary | 6224 | 15/15 | 0 |
| 6 | 12:09:16 | 202.61.201.53 | Germany | 6685 | 15/15 | 0 |
| 7 | 12:09:50 | 185.100.86.127 | Finland | 9717 | 15/15 | 0 |
| 8 | 12:10:45 | 38.45.82.85 | Czechia | 9250 | 15/15 | 0 |
| 9 | 12:11:44 | 13.140.146.242 | France | 7306 | 15/15 | 0 |
| 10 | 12:12:48 | 185.100.86.122 | Finland | 5984 | 15/15 | 0 |
| 11 | 12:13:25 | 85.17.239.176 | Netherlands | 6903 | 15/15 | 0 |
| 12 | 12:14:03 | 38.180.139.110 | United Kingdom | 7232 | 15/15 | 0 |
| 13 | 12:14:45 | 156.67.111.44 | India | 7928 | 15/15 | 0 |
| 14 | 12:15:38 | 138.226.252.55 | Canada | 8109 | 15/15 | 0 |
| 15 | 21:00:12 | 172.232.238.161 | Indonesia | 7862 | 15/15 | 0 |
| 16 | 21:00:57 | 157.254.54.45 | Brazil | 9251 | 13/15 | 0 |
| 17 | 21:04:00 | 57.129.184.50 | United Kingdom | 6476 | 15/15 | 0 |
| 18 | 21:04:30 | 91.226.227.36 | Netherlands | 7575 | 15/15 | 0 |
| 19 | 21:06:47 | — | session failed: no exit | | | |
| 20 | 21:08:40 | 37.221.208.97 | Hungary | 6313 | 16/16 | 0 |
| 21 | 21:10:23 | 185.246.188.207 | Netherlands | 6985 | 16/16 | 0 |
| 22 | 21:11:25 | 38.247.64.27 | Singapore | 6733 | 16/16 | 0 |
| 23 | 21:12:37 | 152.53.135.191 | Germany | 7227 | 16/16 | 0 |
| 24 | 21:13:39 | 91.201.67.36 | Italy | 7140 | 16/16 | 0 |
| 25 | 21:14:44 | 82.221.101.117 | Iceland | 6813 | 16/16 | 0 |
| 26 | 21:15:50 | — | session failed: no exit | | | |
| 27 | 21:17:57 | 38.45.82.85 | Czechia | 6336 | 16/16 | 0 |
| 28 | 21:19:00 | 85.155.176.78 | South Korea | 7444 | 16/16 | 0 |
| 29 | 04:57:08 | 91.226.227.27 | Netherlands | 8804 | 16/16 | 0 |
| 30 | 04:58:13 | 31.97.111.152 | Indonesia | 8213 | 16/16 | 0 |
| 31 | 04:59:31 | 185.246.188.207 | Netherlands | 7951 | 16/16 | 0 |
| 32 | 05:00:57 | 138.226.252.54 | Canada | 6619 | 16/16 | 0 |
| 33 | 18:18:33 | 141.227.135.154 | Czechia | 7250 | 25/25 | 0 |
| 34 | 18:20:04 | — | session failed: operation timed out | | | |
| 35 | 18:21:19 | 185.100.86.120 | Finland | 7098 | 25/25 | 0 |
| 36 | 18:22:29 | 217.28.130.72 | United States | 11671 | 25/25 | 0 |
| 37 | 21:00:09 | — | session failed: no exit | | | |
| 38 | 21:01:58 | 150.251.113.128 | Poland | 6825 | 25/25 | 0 |
| 39 | 21:03:38 | 85.17.180.108 | Netherlands | 5974 | 25/25 | 0 |
| 40 | 21:04:42 | 150.40.126.123 | Serbia | 8021 | 25/25 | 0 |
| 41 | 21:00:10 | 85.17.180.65 | Netherlands | 5909 | 25/25 | 0 |
| 42 | 21:01:18 | 151.241.113.12 | United States | 6819 | 25/25 | 0 |
| 43 | 21:02:20 | 89.36.161.232 | Latvia | 7124 | 25/25 | 0 |
| 44 | 21:03:36 | 103.82.101.181 | France | 5959 | 25/25 | 0 |
| 45 | 21:00:10 | 91.226.227.50 | Netherlands | 7158 | 25/25 | 0 |
| 46 | 21:02:10 | 128.127.180.97 | Belgium | 8148 | 25/25 | 0 |
| 47 | 21:03:34 | 128.127.180.191 | Belgium | 8546 | 25/25 | 0 |
| 48 | 21:04:58 | 129.232.173.98 | South Africa | 8128 | 25/25 | 0 |
| 49 | 21:00:12 | 57.131.13.70 | Italy | 7604 | 25/25 | 0 |
| 50 | 21:01:27 | 5.188.183.170 | Spain | 8722 | 25/25 | 0 |
| 51 | 21:02:52 | 91.226.227.216 | Netherlands | 8102 | 25/25 | 0 |
| 52 | 21:04:14 | 152.53.144.147 | Germany | 5935 | 25/25 | 0 |

## Bypass detection

`src/guard.mjs` hooks `net.Socket.prototype.connect` in the Node process. Mixnet traffic travels inside the Nym client's own transport and never opens a direct socket to the destination, so **any** direct connect to a non-Nym host after the tunnel is armed is a clearnet leak. Across all sessions above: 0 app-level direct connects, 0 leaks. The guard is not decorative: `GET /leaktest` makes one deliberate plain `fetch()` on demand and the guard reports it (`detected:true`, `example.com:443`).

## Tunnel lifetime (long-running service)

A mixnet tunnel can go silently dead (exit stops answering while the client still reports `connected`). The service detects this with its own heartbeat (20 s period, 2 misses → restart with a fresh tunnel; detection ≤ ~40 s) and logs every such restart. Since 2026-12-28T19:11Z: **5** heartbeat-detected tunnel deaths; tunnel age at death: min 66 s, median 1385 s, max 6497 s. During a restart requests fail closed (HTTP 5xx) — they are never sent over clearnet.

| detected (UTC) | tunnel age | reason |
|---|---|---|
| 2026-12-28T19:11:42 | 1385 s | 2 consecutive heartbeat failures: The operation was aborted due to tim |
| 2026-12-28T19:19:22 | 450 s | 2 consecutive heartbeat failures: The operation was aborted due to tim |
| 2026-12-29T15:12:47 | 66 s | startup failed: operation timed out |
| 2026-12-29T17:01:14 | 6497 s | 2 consecutive heartbeat failures: The operation was aborted due to tim |
| 2026-12-31T16:27:39 | 3417 s | 2 consecutive heartbeat failures: The operation was aborted due to tim |

## Honest limits

- Not every session comes up: failed sessions and failed requests are kept in the tables above, not filtered out.
- Exit choice is the network's, per session; a long-lived service keeps one exit until it reconnects.
- Cold requests cost seconds (handshake through 3 mix hops + cover traffic). Fine for wallet/agent reads, not for HFT.
- Country comes from public geo-IP lookups made *through* the tunnel; geo databases can be wrong about datacenter IPs.
- Sample size is 48 sessions from one origin host; it shows the system works and how it behaves, not network-wide statistics.
