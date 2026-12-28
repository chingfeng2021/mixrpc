# mixrpc — routing measurement report

Generated 2026-12-28T18:41:49.204Z from `report/samples.jsonl` by `bin/route_report.mjs`.
Every number below is measured, not estimated. Reproduce: `node bin/route_probe.mjs >> report/samples.jsonl` (one line = one fresh mixnet session), then `node bin/route_report.mjs`.

## Headline

| | |
|---|---|
| Independent mixnet sessions | **14** ok / 14 attempted |
| Requests sent through the mixnet | **210** ok / 210 (100.0%) |
| Flow types covered | **5** (3 BSC JSON-RPC methods, plain HTTPS GET, DNS) |
| Distinct exit IPs observed | **14** in **12** countries |
| Sessions where exit IP == real IP | **0** |
| Direct (clearnet) connects by app traffic after tunnel armed | **0** — leaks: **0** |
| Tunnel setup time | median 7232 ms, p90 9250 ms |

Real origin: 104.129.181.135 (Canada). The BSC RPC node and every other destination only ever saw the exit IPs below.

## Outbound flow inventory (mixnet vs clearnet)

Every outbound connection the service makes, where it goes, and why. Live copy: `GET /status` → `guard.clearnetHosts` (every host the process ever opened a direct socket to) `guard.clearnetAfterArm` (app-level direct connects after the tunnel is armed — must stay empty), `guard.nymInfraAfterArm` (Nym topology refresh / entry-gateway reconnects, the exceptions listed below) and `guard.selfTestAfterArm` (the deliberate `/leaktest` request).

| Flow | Destination | Route | When | Why / exception |
|---|---|---|---|---|
| BSC JSON-RPC (`POST /rpc`, all methods) | BSC RPC node | **mixnet** | every request | the product; there is no clearnet fallback — if the tunnel is down the request fails (fail-closed) |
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
| BSC `eth_blockNumber` (HTTPS POST) | 42 | 100.0% | 347 | 7554 | 733 | 1107 |
| BSC `eth_call` CAKE.totalSupply (HTTPS POST) | 42 | 100.0% | 73 | 826 | 759 | 1306 |
| BSC `eth_getBalance` (HTTPS POST) | 42 | 100.0% | 71 | 738 | 685 | 1043 |
| HTTPS GET (exit-IP echo) | 42 | 100.0% | 82 | 6730 | 861 | 2107 |
| DNS resolution inside the mixnet | 42 | 100.0% | - | - | 3233 | 5089 |

DNS: names are resolved inside the tunnel (`mixDNS`), so the local resolver never learns which chain endpoint is being queried. Cached answers (<5 ms) are excluded from the warm figures.

## Exit distribution

Each session builds a new client identity and the network assigns an exit gateway; we do not pin one.

```
France           ████████████████████ 2
Finland          ████████████████████ 2
Belgium          ██████████ 1
Singapore        ██████████ 1
Taiwan           ██████████ 1
Hungary          ██████████ 1
Germany          ██████████ 1
Czechia          ██████████ 1
Netherlands      ██████████ 1
United Kingdom   ██████████ 1
India            ██████████ 1
Canada           ██████████ 1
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

## Bypass detection

`src/guard.mjs` hooks `net.Socket.prototype.connect` in the Node process. Mixnet traffic travels inside the Nym client's own transport and never opens a direct socket to the destination, so **any** direct connect to a non-Nym host after the tunnel is armed is a clearnet leak. Across all sessions above: 0 app-level direct connects, 0 leaks. The guard is not decorative: `GET /leaktest` makes one deliberate plain `fetch()` on demand and the guard reports it (`detected:true`, `example.com:443`).

## Honest limits

- Exit choice is the network's, per session; a long-lived service keeps one exit until it reconnects.
- Cold requests cost seconds (handshake through 3 mix hops + cover traffic). Fine for wallet/agent reads, not for HFT.
- Country comes from public geo-IP lookups made *through* the tunnel; geo databases can be wrong about datacenter IPs.
- Sample size is 14 sessions from one origin host; it shows the system works and how it behaves, not network-wide statistics.
