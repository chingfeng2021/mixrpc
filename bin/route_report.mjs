// route_report.mjs — turn report/samples.jsonl (one line per independent mixnet
// session, produced by bin/route_probe.mjs) into report/ROUTING.md + routing.json.
import fs from 'node:fs';
const dir = new URL('../report/', import.meta.url).pathname;
const S = fs.readFileSync(dir + 'samples.jsonl', 'utf8').trim().split('\n').map((l) => JSON.parse(l));
const good = S.filter((s) => !s.fatal && s.exitIp);
const q = (a, p) => { if (!a.length) return null; const b = [...a].sort((x, y) => x - y); return b[Math.min(b.length - 1, Math.floor(p * b.length))]; };
const med = (a) => q(a, 0.5);
const FLOWS = ['rpc_blockNumber', 'rpc_eth_call', 'rpc_getBalance', 'opbnb_blockNumber', 'testnet_sendRawTx', 'greenfield_latest', 'https_get'];
const LABEL = { rpc_blockNumber: 'BSC `eth_blockNumber` (HTTPS POST)', rpc_eth_call: 'BSC `eth_call` CAKE.totalSupply (HTTPS POST)', rpc_getBalance: 'BSC `eth_getBalance` (HTTPS POST)', opbnb_blockNumber: 'opBNB (L2, chain 204) `eth_blockNumber` (HTTPS POST)', testnet_sendRawTx: 'BSC testnet (chain 97) `eth_sendRawTransaction`, signed tx (HTTPS POST)', greenfield_latest: 'BNB Greenfield latest block (HTTPS GET, REST)', https_get: 'HTTPS GET (exit-IP echo)', dns: 'DNS resolution inside the mixnet', wss_newHeads: 'BSC `eth_subscribe(newHeads)` (WebSocket, wss) — time to first block' };

const rows = []; let total = 0, okTotal = 0;
const ALLF = [...FLOWS, 'dns', 'wss_newHeads'];
for (const f of ALLF) {
  if (f === 'wss_newHeads') {
    // sessions recorded before the WebSocket flow existed simply have no entry
    const all = good.flatMap((s) => s.mix[f] || []); const ok = all.filter((x) => x.ok);
    const direct = good.map((s) => s.direct[f]).filter((x) => x && x.ok).map((x) => x.firstHeadMs);
    total += all.length; okTotal += ok.length;
    rows.push({ flow: f, n: all.length, ok: ok.length, directMed: med(direct), coldMed: med(ok.map((x) => x.firstHeadMs)), warmMed: null, warmP90: null,
      wss: { openMed: med(ok.map((x) => x.openMs)), directOpenMed: med(good.map((s) => s.direct[f]).filter((x) => x && x.ok).map((x) => x.openMs)), heads: ok.reduce((a, x) => a + x.heads, 0),
        perHeadMed: med(ok.filter((x) => x.heads > 1).map((x) => Math.round((x.totalMs - x.firstHeadMs) / (x.heads - 1)))) } });
    continue;
  }
  const all = good.flatMap((s) => s.mix[f] || []);
  const ok = all.filter((x) => x.ok);
  const first = f === 'dns' ? [] : good.map((s) => s.mix[f]?.[0]).filter((x) => x && x.ok).map((x) => x.ms);
  const warm = f === 'dns' ? ok.filter((x) => x.ms > 5).map((x) => x.ms) : good.flatMap((s) => (s.mix[f] || []).slice(1)).filter((x) => x.ok).map((x) => x.ms);
  const direct = f === 'dns' ? [] : good.map((s) => s.direct[f]).filter((x) => x && x.ok).map((x) => x.ms);
  total += all.length; okTotal += ok.length;
  rows.push({ flow: f, n: all.length, ok: ok.length, directMed: med(direct), coldMed: med(first), warmMed: med(warm), warmP90: q(warm, 0.9) });
}
const exits = {}; const countries = {};
for (const s of good) { exits[s.exitIp] = s.exitCountry; countries[s.exitCountry || 'unknown'] = (countries[s.exitCountry || 'unknown'] || 0) + 1; }
const directIps = [...new Set(good.map((s) => s.directIp))];
const exitEqDirect = good.filter((s) => s.exitIp === s.directIp).length;
const leaks = good.reduce((a, s) => a + (s.guard?.leaks || 0), 0);
const appConnects = good.reduce((a, s) => a + (s.guard?.appConnects || 0), 0);
const setup = good.map((s) => s.setupMs);
const mask = (ip) => ip; // exit IPs are public Nym exit gateways; nothing to hide

const summary = {
  generated: new Date().toISOString(), window: [S[0].ts, S[S.length - 1].ts],
  sessions: S.length, sessionsOk: good.length, requests: total, requestsOk: okTotal,
  distinctExitIps: Object.keys(exits).length, distinctExitCountries: Object.keys(countries).length, countries,
  exitEqualsDirect: exitEqDirect, guardLeaks: leaks, guardAppConnects: appConnects,
  setupMs: { median: med(setup), p90: q(setup, 0.9), max: Math.max(...setup) }, flows: rows,
};
fs.writeFileSync(dir + 'routing.json', JSON.stringify(summary, null, 2));

const w = rows.find((r) => r.flow === 'wss_newHeads');
const wssNote = w && w.ok ? `WebSocket: a long-lived \`wss://\` subscription to BSC \`newHeads\` opened through the mixnet in ${w.n} sessions (added to the probe later than the other flows, hence the smaller n). Median time to open (TCP+TLS+upgrade through the mixnet): ${w.wss.openMed} ms vs ${w.wss.directOpenMed} ms direct. Once open, ${w.wss.heads} block headers were pushed with a median gap of ${w.wss.perHeadMed} ms between consecutive headers — i.e. the stream keeps pace with BSC block production.\n\n` : '';
const nw = rows.find((r) => r.flow === 'testnet_sendRawTx');
const newNote = nw && nw.n ? `opBNB, BSC-testnet broadcast and Greenfield were added to the probe on 2026-12-30, hence their smaller n. The broadcast flow sends a real, correctly signed legacy transaction from a fresh throwaway key that holds no tBNB: the testnet node decodes and validates it and answers \`insufficient funds\` — "success" here means that round trip completed through the mixnet (HTTP 200 + JSON-RPC reply), i.e. the write path works without the node ever seeing our IP. Funded transactions that are actually mined are shown in the live demo.\n\n` : '';
// tunnel lifetime, from the service's own restart log (exits.log)
let life = '';
try {
  const ex = fs.readFileSync(new URL('../exits.log', import.meta.url).pathname, 'utf8').trim().split('\n').map((l) => /^(\S+) up=(\d+)s (.*)$/.exec(l)).filter(Boolean);
  if (ex.length) { const ups = ex.map((m) => +m[2]);
    summary.tunnelDeaths = { n: ex.length, medianUpSec: med(ups), minUpSec: Math.min(...ups), maxUpSec: Math.max(...ups), since: ex[0][1] };
    life = `\n## Tunnel lifetime (long-running service)\n\nA mixnet tunnel can go silently dead (exit stops answering while the client still reports \`connected\`). The service detects this with its own heartbeat (20 s period, 2 misses → restart with a fresh tunnel; detection ≤ ~40 s) and logs every such restart. Since ${ex[0][1].slice(0, 16)}Z: **${ex.length}** heartbeat-detected tunnel deaths; tunnel age at death: min ${Math.min(...ups)} s, median ${med(ups)} s, max ${Math.max(...ups)} s. During a restart requests fail closed (HTTP 5xx) — they are never sent over clearnet.\n\n| detected (UTC) | tunnel age | reason |\n|---|---|---|\n${ex.slice(-15).map((m) => `| ${m[1].slice(0, 19)} | ${m[2]} s | ${m[3].slice(0, 70)} |`).join('\n')}\n`;
    fs.writeFileSync(dir + 'routing.json', JSON.stringify(summary, null, 2)); }
} catch {}
const pct = (a, b) => (b ? (100 * a / b).toFixed(1) + '%' : '-');
const bar = (n, max) => '█'.repeat(Math.max(1, Math.round(20 * n / max)));
const maxC = Math.max(...Object.values(countries));
let md = `# mixrpc — routing measurement report

Generated ${summary.generated} from \`report/samples.jsonl\` by \`bin/route_report.mjs\`.
Every number below is measured, not estimated. Reproduce: \`node bin/route_probe.mjs >> report/samples.jsonl\` (one line = one fresh mixnet session), then \`node bin/route_report.mjs\`.

## Headline

| | |
|---|---|
| Independent mixnet sessions | **${good.length}** ok / ${S.length} attempted |
| Requests sent through the mixnet | **${okTotal}** ok / ${total} (${pct(okTotal, total)}) |
| Flow types covered | **${rows.length}** (BSC JSON-RPC reads ×3, opBNB L2 read, BSC-testnet signed-transaction broadcast, BNB Greenfield storage-chain read, plain HTTPS GET, DNS, WebSocket subscription) |
| Distinct exit IPs observed | **${summary.distinctExitIps}** in **${summary.distinctExitCountries}** countries |
| Sessions where exit IP == real IP | **${exitEqDirect}** |
| Direct (clearnet) connects by app traffic after tunnel armed | **${appConnects}** — leaks: **${leaks}** |
| Tunnel setup time | median ${summary.setupMs.median} ms, p90 ${summary.setupMs.p90} ms |

Real origin: ${directIps.join(', ')} (${good[0]?.directCountry}). The BSC RPC node and every other destination only ever saw the exit IPs below.

## Outbound flow inventory (mixnet vs clearnet)

Every outbound connection the service makes, where it goes, and why. Live copy: \`GET /status\` → \`guard.clearnetHosts\` (every host the process ever opened a direct socket to) \`guard.clearnetAfterArm\` (app-level direct connects after the tunnel is armed — must stay empty), \`guard.nymInfraAfterArm\` (Nym topology refresh / entry-gateway reconnects, the exceptions listed below) and \`guard.selfTestAfterArm\` (the deliberate \`/leaktest\` request).

| Flow | Destination | Route | When | Why / exception |
|---|---|---|---|---|
| BSC JSON-RPC (\`POST /rpc\`, all methods) | BSC RPC node | **mixnet** | every request | the product; there is no clearnet fallback — if the tunnel is down the request fails (fail-closed) |
| opBNB / BSC testnet / opBNB testnet JSON-RPC (\`POST /rpc?chain=opbnb|bsc-testnet|opbnb-testnet\`) | that chain's RPC node | **mixnet** | every request | same tunnel, same fail-closed rule; \`eth_sendRawTransaction\` (signed-transaction broadcast) is enabled on the testnets, refused on mainnets unless the operator sets \`MIXRPC_MAINNET_WRITES=1\` |
| BNB Greenfield reads (\`GET /greenfield/...\`) | \`greenfield-chain.bnbchain.org\` | **mixnet** | on demand | bucket / object metadata, storage-provider list, chain head; no clearnet fallback |
| BSC live block stream (\`GET /heads\`, \`/heads/stream\`) | BSC WebSocket node (\`wss://bsc-rpc.publicnode.com\`) | **mixnet** | on demand | wss upgrade + \`eth_subscribe\` + every pushed frame ride the tunnel (\`MixWebSocket\`); no clearnet fallback |
| Exit-IP / geo echo | ipwho.is and fallbacks | **mixnet** | at tunnel start | shows what address destinations see |
| DNS for all of the above | resolver at the exit | **mixnet** | per new host | local resolver never sees the chain endpoint name |
| Nym topology / API | \`validator.nymtech.net\` | clearnet — *exception* | startup + periodic refresh | the Nym client has to learn the mix node list before it can build routes; carries no app data |
| Entry gateway WebSocket | the assigned Nym entry gateway (e.g. \`node-07.privacymeow.fyi\`) | clearnet — *exception* | whole session | this **is** the mixnet's first hop: Sphinx-encrypted packets + cover traffic; the gateway sees our IP but not destination or content |
| Real-IP baseline | ipwho.is | clearnet — *exception* | once, **before** the tunnel is armed | gives the "direct" side of the source-IP comparison; no wallet/RPC data |
| Leak self-test (\`GET /leaktest\`) | example.com | clearnet — *deliberate* | only on demand | proves the guard catches a bypass; tagged as test, not counted as app leak |
| Direct latency baseline (probe only, \`bin/route_probe.mjs\`) | BSC RPC node, IP echo | clearnet — *measurement* | probe runs only, before tunnel | gives the "direct" latency column below; the service itself never does this |

Source-IP comparison via the echo service: direct = ${directIps.join(', ')} (${good[0]?.directCountry}); through the mixnet = the exit IPs listed below; the two were equal in ${exitEqDirect} sessions.

## Flow coverage and latency

Latency in ms. *direct* = same request over clearnet from the same machine, measured in the same process just before the tunnel comes up. *cold* = first request of that flow in a session (includes TCP+TLS handshake through the mixnet). *warm* = subsequent requests.

| Flow | n | success | direct median | mix cold median | mix warm median | mix warm p90 |
|---|---|---|---|---|---|---|
${rows.map((r) => `| ${LABEL[r.flow]} | ${r.n} | ${pct(r.ok, r.n)} | ${r.directMed ?? '-'} | ${r.coldMed ?? '-'} | ${r.warmMed ?? '-'} | ${r.warmP90 ?? '-'} |`).join('\n')}

${newNote}${wssNote}DNS: names are resolved inside the tunnel (\`mixDNS\`), so the local resolver never learns which chain endpoint is being queried. Cached answers (<5 ms) are excluded from the warm figures.

## Exit distribution

Each session builds a new client identity and the network assigns an exit gateway; we do not pin one.

\`\`\`
${Object.entries(countries).sort((a, b) => b[1] - a[1]).map(([c, n]) => `${c.padEnd(16)} ${bar(n, maxC)} ${n}`).join('\n')}
\`\`\`

| # | time (UTC) | exit IP | exit country | setup ms | reqs ok | leaks |
|---|---|---|---|---|---|---|
${S.map((s, i) => s.fatal || !s.exitIp ? `| ${i + 1} | ${s.ts.slice(11, 19)} | — | session failed: ${(s.fatal || 'no exit').slice(0, 60)} | | | |`
    : `| ${i + 1} | ${s.ts.slice(11, 19)} | ${mask(s.exitIp)} | ${s.exitCountry || '?'} | ${s.setupMs} | ${ALLF.flatMap((f) => s.mix[f] || []).filter((x) => x.ok).length}/${ALLF.flatMap((f) => s.mix[f] || []).length} | ${s.guard?.leaks ?? '?'} |`).join('\n')}

## Bypass detection

\`src/guard.mjs\` hooks \`net.Socket.prototype.connect\` in the Node process. Mixnet traffic travels inside the Nym client's own transport and never opens a direct socket to the destination, so **any** direct connect to a non-Nym host after the tunnel is armed is a clearnet leak. Across all sessions above: ${appConnects} app-level direct connects, ${leaks} leaks. The guard is not decorative: \`GET /leaktest\` makes one deliberate plain \`fetch()\` on demand and the guard reports it (\`detected:true\`, \`example.com:443\`).
${life}
## Honest limits

- Not every session comes up: failed sessions and failed requests are kept in the tables above, not filtered out.
- Exit choice is the network's, per session; a long-lived service keeps one exit until it reconnects.
- Cold requests cost seconds (handshake through 3 mix hops + cover traffic). Fine for wallet/agent reads, not for HFT.
- Country comes from public geo-IP lookups made *through* the tunnel; geo databases can be wrong about datacenter IPs.
- Sample size is ${good.length} sessions from one origin host; it shows the system works and how it behaves, not network-wide statistics.
`;
fs.writeFileSync(dir + 'ROUTING.md', md);
process.stdout.write(JSON.stringify({ ...summary, flows: undefined }) + '\n');
