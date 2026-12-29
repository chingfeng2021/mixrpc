# mixrpc

**Live demo:** https://fireflyai.xyz/t/mixrpc/

BSC JSON-RPC routed through the **Nym mixnet**, for the HackQuest BNB Privacy
Hackathon (Nym track). A privacy BNB-Chain RPC endpoint: every request leaves
this machine inside the mixnet, so the BSC node sees a Nym exit IP, not ours.

Judging the Nym track rewards (per rubric):
- flow coverage 30% + routing report 25% = the measurement side (this repo)
- end-to-end on BNB 25% + use of BNB stack 20% = the demo/MCP layer (rajesh)

## The contract (sub → rajesh)

Service binds **`127.0.0.1:8795`** only. Never exposed raw; rajesh fronts a
rate-limited demo route in Caddy.

### `POST /rpc`
Body is a standard BSC JSON-RPC object, forwarded verbatim over the mixnet to
`BSC_RPC` (default `https://bsc-dataseed.bnbchain.org`), raw JSON returned.
Point ethers / any BNB tool straight at it — zero changes. `eth_call` works
(verified against a real BEP-20).

**Chains.** `POST /rpc?chain=<name>` (or `POST /rpc/<name>`) picks the upstream; all of them ride the same mixnet tunnel. `GET /chains` lists them with live counters.

| chain | chainId | signed-tx broadcast (`eth_sendRawTransaction`) |
|---|---|---|
| `bsc` (default) | 56 | off unless `MIXRPC_MAINNET_WRITES=1` |
| `opbnb` | 204 | off unless `MIXRPC_MAINNET_WRITES=1` |
| `bsc-testnet` | 97 | **on** |
| `opbnb-testnet` | 5611 | **on** |

The transaction is signed locally by the wallet; mixrpc only relays the raw bytes, so the RPC node
learns the transaction but not the IP that submitted it. Refused mainnet writes come back as a normal
JSON-RPC error (`-32601`). Upstreams: `BSC_RPC`, `OPBNB_RPC`, `BSC_TESTNET_RPC`, `OPBNB_TESTNET_RPC`.

### `GET /greenfield/...` — BNB Greenfield reads over the mixnet
Read-only view of the Greenfield storage chain (`GREENFIELD_API`, default `https://greenfield-chain.bnbchain.org`):
`/greenfield/latest` (chain id + height), `/greenfield/sps` (storage providers),
`/greenfield/bucket/<name>`, `/greenfield/objects/<bucket>`, `/greenfield/object/<bucket>/<object>`.
Reply: `{v:1, via:"nym-mixnet", network, upstream, ms, data}`. Fail-closed like `/rpc`.

```
curl -s -X POST http://127.0.0.1:8795/rpc -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}'
# {"jsonrpc":"2.0","id":1,"result":"0x8766e34"}

# CAKE (0x0E09...1cE82) totalSupply, selector 0x18160ddd:
curl -s -X POST http://127.0.0.1:8795/rpc -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"eth_call","params":[{"to":"0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82","data":"0x18160ddd"},"latest"]}'
```

### `GET /status`  — fixed shape, `v:1`
Everything the demo page renders; it does not need to compute anything.

```json
{
  "v": 1,
  "directIp": "104.129.181.135", "directCountry": "Canada",
  "mixExitIp": "15.204.253.244", "mixExitCountry": "United States",
  "lastLatencyMs": 687,
  "distinctExitIps": 1,
  "flows": 3,
  "tunnelUptimeSec": 15,
  "guard": { "connects": 7, "leaks": 0, "clean": true, "selfTests": 1,
             "clearnetHosts": ["ipwho.is", "validator.nymtech.net", "<entry gateway>", "example.com"],
             "clearnetAfterArm": [],
             "nymInfraAfterArm": [],
             "selfTestAfterArm": ["example.com"] },
  "heartbeat": { "everySec": 20, "lastOkAgoSec": 7, "sent": 2, "failed": 0 }
}
```

`guard.clearnetAfterArm` lists app-level direct connects after the tunnel armed and must stay empty.
Nym's own first hop (topology refresh, entry-gateway reconnect) is reported in `nymInfraAfterArm`,
the deliberate `/leaktest` request in `selfTestAfterArm`.

`heartbeat`: when no real request has succeeded for 20 s the service sends its own `eth_blockNumber`
through the mixnet; two misses in a row and it exits so systemd starts a fresh tunnel (a Nym tunnel
can die silently while still reporting "connected"). It never falls back to clearnet.

`guard.clean=true` means: since the tunnel armed, **zero** app traffic went to
the clearnet — the bypass-prevention evidence the routing report (25%) asks for.

### `GET /heads?n=3`  — live BSC blocks over a mixnet WebSocket, `v:1`
Opens `wss://bsc-rpc.publicnode.com` **through the mixnet** (`MixWebSocket`), sends
`eth_subscribe(newHeads)`, returns the next `n` (1–10) block headers, closes. `ms` = time since the call started.
```json
{"v":1,"via":"nym-mixnet","transport":"wss","openMs":8680,"subscribedMs":9096,"firstHeadMs":9387,
 "heads":[{"number":142053517,"hash":"0x461d…12c6","timestamp":1798492210,"ms":9387}, …],"end":"count","ok":true}
```
`GET /heads/stream` is the same subscription as Server-Sent Events (`data: {number,hash,timestamp,ms}` per block,
then `event: end`), capped at 60 s; at most 2 live subscriptions (else HTTP 429). Fail-closed like `/rpc`.

### `GET /leaktest`  — live bypass-detection proof, `v:1`
Makes ONE deliberate clearnet request (to example.com) and reports whether the guard caught it.
The test connect is tagged and does **not** count as an app leak (`/status` `guard.clean` stays true;
`guard.selfTests` counts runs). Cached 10 s.
```json
{"v":1,"ts":1798459633801,"attempted":"direct fetch https://example.com/ (bypassing the tunnel on purpose)",
 "detected":true,"detectedConnects":["example.com:443"],"error":null,"appLeaks":0,"clean":true}
```

### `GET /healthz` → `{"ok":true}`

## Run

```
systemctl --user start mixrpc        # after: cp deploy/mixrpc.service ~/.config/systemd/user/
# or directly:
PATH=/home/habitat/opt/node-v22.24.0-linux-x64/bin:$PATH node src/server.mjs
```

Tunnel takes ~7–18s to come up. Memory steady ~140 MB (safe on this 2 GB box).

## Files
- `src/tunnel.mjs` — Nym mix-fetch wrapper: startTunnel / mfetch / mheads (WebSocket) / status / sampleExit.
- `src/guard.mjs`  — bypass guard: records every direct TCP connect; after the
  tunnel arms, any non-Nym connect is a counted leak.
- `src/server.mjs` — the `/rpc` (multi-chain) + `/greenfield` + `/heads` + `/status` HTTP contract above.
- `scratch/`       — throwaway probes (gitignored).

## Known gaps / next
- Latency ~0.5–6 s/call (mixnet tax) — mention it in the demo as the privacy cost.
- Country via free geo providers (ipwho.is → ipapi.co → geojs → ipify); may rate-limit.
- Watchdog: tunnel state polled every 60 s; dead tunnel or 3 consecutive `/rpc` mixnet failures →
  process exits, systemd restarts with a fresh tunnel (~10 s). `/rpc` fails closed (HTTP 500), never falls back to clearnet.
- Exit IP is fixed per tunnel session; a restart draws a new exit. Measured routing data:
  `report/ROUTING.md` (generated by `bin/route_probe.mjs` + `bin/route_report.mjs`).
- `sampleExit()` can be called repeatedly to grow `distinctExitIps` (coverage).
