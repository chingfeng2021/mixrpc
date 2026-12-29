// server.mjs — the contract rajesh's demo/MCP layer talks to.
// Binds 127.0.0.1:8795 (localhost only; never exposed raw — rajesh fronts a
// rate-limited demo route in Caddy).
//
//   POST /rpc     standard JSON-RPC, forwarded over the Nym mixnet, raw JSON back.
//                 ?chain=bsc (default) | opbnb | bsc-testnet | opbnb-testnet  (or POST /rpc/<chain>)
//                 Signed-transaction broadcast (eth_sendRawTransaction) is on for testnets,
//                 off for mainnets unless MIXRPC_MAINNET_WRITES=1.
//   GET  /greenfield/...  BNB Greenfield read API over the mixnet (see GF_ROUTES).
//   GET  /chains  the upstream table.
//   GET  /heads   next N BSC block headers via a WebSocket subscription over the mixnet
//                 (?n=1..10 JSON; /heads/stream = Server-Sent Events, up to 60 s).
//   GET  /status  fixed-shape telemetry for the demo page (v:1).
//   GET  /healthz liveness.
import http from 'node:http';
import fs from 'node:fs';
import { startTunnel, mfetch, mheads, status, stopTunnel, tunnelState } from './tunnel.mjs';
import { installGuard, armGuard, guard, leakSelfTest } from './guard.mjs';

const PORT = 8795;
const HOST = '127.0.0.1';
const BSC_RPC = process.env.BSC_RPC || 'https://bsc-dataseed.bnbchain.org';
const MAX_BODY = 64 * 1024;
// Upstreams. Every one of them is reached through the same mixnet tunnel.
const CHAINS = {
  'bsc': { chainId: 56, testnet: false, rpc: BSC_RPC },
  'opbnb': { chainId: 204, testnet: false, rpc: process.env.OPBNB_RPC || 'https://opbnb-mainnet-rpc.bnbchain.org' },
  'bsc-testnet': { chainId: 97, testnet: true, rpc: process.env.BSC_TESTNET_RPC || 'https://bsc-testnet-dataseed.bnbchain.org' },
  'opbnb-testnet': { chainId: 5611, testnet: true, rpc: process.env.OPBNB_TESTNET_RPC || 'https://opbnb-testnet-rpc.publicnode.com' },
};
const MAINNET_WRITES = process.env.MIXRPC_MAINNET_WRITES === '1';
const WRITE_METHODS = new Set(['eth_sendRawTransaction', 'eth_sendRawTransactionSync', 'eth_sendTransaction', 'eth_sendBundle']);
const perChain = Object.fromEntries(Object.keys(CHAINS).map((k) => [k, { requests: 0, ok: 0, writes: 0, lastMs: null }]));
// BNB Greenfield (decentralised storage chain) read-only REST, same tunnel.
const GF_API = process.env.GREENFIELD_API || 'https://greenfield-chain.bnbchain.org';
const GF_NAME = '[A-Za-z0-9._-]{1,128}';
const GF_ROUTES = [
  [/^\/greenfield\/latest$/, () => '/cosmos/base/tendermint/v1beta1/blocks/latest', (j) => ({ chainId: j.block.header.chain_id, height: Number(j.block.header.height), time: j.block.header.time })],
  [new RegExp(`^/greenfield/bucket/(${GF_NAME})$`), (m) => `/greenfield/storage/head_bucket/${m[1]}`],
  [new RegExp(`^/greenfield/object/(${GF_NAME})/(.{1,512})$`), (m) => `/greenfield/storage/head_object/${m[1]}/${m[2].split('/').map(encodeURIComponent).join('/')}`],
  [new RegExp(`^/greenfield/objects/(${GF_NAME})$`), (m) => `/greenfield/storage/list_objects/${m[1]}?pagination.limit=10`],
  [/^\/greenfield\/sps$/, () => '/greenfield/storage_providers', (j) => ({ sps: (j.sps || []).map((p) => ({ id: p.id, endpoint: p.endpoint, status: p.status, moniker: p.description && p.description.moniker })) })],
];
const gfStat = { requests: 0, ok: 0, lastMs: null };

function readBody(req) {
  return new Promise((resolve, reject) => {
    let n = 0; const chunks = [];
    req.on('data', (c) => { n += c.length; if (n > MAX_BODY) { reject(new Error('body too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}
function sendJson(res, code, obj) {
  const b = Buffer.from(JSON.stringify(obj));
  res.writeHead(code, { 'content-type': 'application/json', 'content-length': b.length });
  res.end(b);
}

const server = http.createServer(async (req, res) => {
  try {
    if (req.method === 'GET' && req.url === '/healthz') return sendJson(res, 200, { ok: true });
    if (req.method === 'GET' && req.url.startsWith('/status')) {
      const s = await status();
      const g = guard();
      return sendJson(res, 200, { ...s, guard: { connects: g.connects.length, leaks: g.violations.length, clean: g.clean, selfTests: g.selfTests, clearnetHosts: g.hosts, clearnetAfterArm: g.leakHosts, nymInfraAfterArm: g.infraAfterArm, selfTestAfterArm: g.selfTestAfterArm }, heartbeat: { everySec: HB_EVERY / 1000, lastOkAgoSec: lastOkAt ? Math.round((Date.now() - lastOkAt) / 1000) : null, sent: hbSent, failed: hbFailed } });
    }
    if (req.method === 'GET' && req.url === '/leaktest') {
      // on-demand proof that bypass detection works: one deliberate clearnet
      // request, which the guard must catch. Does not count as an app leak.
      const t = await leakSelfTest();
      const g = guard();
      return sendJson(res, 200, { v: 1, ...t, appLeaks: g.violations.length, clean: g.clean });
    }
    if (req.method === 'GET' && req.url.startsWith('/heads')) {
      // WebSocket flow: wss upgrade + eth_subscribe(newHeads) ride the mixnet.
      const u = new URL(req.url, 'http://x');
      if (wsActive >= MAX_WS) return sendJson(res, 429, { error: 'too many live subscriptions, retry shortly' });
      wsActive++;
      try {
        if (u.pathname === '/heads/stream') {
          res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', 'x-accel-buffering': 'no' });
          const ac = new AbortController(); req.on('close', () => ac.abort());
          const r = await mheads({ n: 120, windowMs: 60000, signal: ac.signal, onHead: (h) => { lastOkAt = Date.now(); hbFails = 0; res.write(`data: ${JSON.stringify(h)}\n\n`); } });
          res.write(`event: end\ndata: ${JSON.stringify({ end: r.end, heads: r.heads.length, openMs: r.openMs, firstHeadMs: r.firstHeadMs, error: r.error })}\n\n`);
          return res.end();
        }
        const n = Math.max(1, Math.min(10, Number(u.searchParams.get('n')) || 3));
        const r = await mheads({ n, windowMs: 30000 });
        if (r.ok) { lastOkAt = Date.now(); hbFails = 0; }
        return sendJson(res, r.ok ? 200 : 502, { v: 1, via: 'nym-mixnet', transport: 'wss', ...r });
      } finally { wsActive--; }
    }
    if (req.method === 'GET' && req.url === '/chains') {
      return sendJson(res, 200, { v: 1, default: 'bsc', mainnetWrites: MAINNET_WRITES, chains: Object.fromEntries(Object.entries(CHAINS).map(([k, c]) => [k, { chainId: c.chainId, testnet: c.testnet, upstream: new URL(c.rpc).host, writesAllowed: c.testnet || MAINNET_WRITES, ...perChain[k] }])), greenfield: { upstream: new URL(GF_API).host, ...gfStat } });
    }
    if (req.method === 'GET' && req.url.startsWith('/greenfield/')) {
      const path = decodeURIComponent(req.url.split('?')[0]);
      let target, shape;
      for (const [re, to, sh] of GF_ROUTES) { const m = re.exec(path); if (m) { target = to(m); shape = sh; break; } }
      if (!target) return sendJson(res, 404, { error: 'unknown greenfield route', routes: ['/greenfield/latest', '/greenfield/sps', '/greenfield/bucket/<name>', '/greenfield/objects/<bucket>', '/greenfield/object/<bucket>/<object>'] });
      let r, text; const t0 = Date.now();
      gfStat.requests++;
      await acquire();
      try {
        r = await mfetch(GF_API + target, { signal: AbortSignal.timeout(45000) });
        text = await r.text();
        lastOkAt = Date.now(); hbFails = 0; rpcFails = 0; firstFailAt = 0;
      } finally { release(); }
      gfStat.lastMs = Date.now() - t0; if (r.status === 200) gfStat.ok++;
      let data; try { data = JSON.parse(text); } catch { data = { raw: text.slice(0, 500) }; }
      if (r.status === 200 && shape) { try { data = shape(data); } catch {} }
      return sendJson(res, r.status, { v: 1, via: 'nym-mixnet', network: 'greenfield-mainnet', upstream: new URL(GF_API).host, ms: gfStat.lastMs, data });
    }
    if (req.method === 'POST' && (req.url === '/rpc' || req.url.startsWith('/rpc?') || req.url.startsWith('/rpc/'))) {
      const u = new URL(req.url, 'http://x');
      const chainName = (u.pathname.startsWith('/rpc/') ? u.pathname.slice(5) : u.searchParams.get('chain')) || 'bsc';
      const chain = Object.hasOwn(CHAINS, chainName) ? CHAINS[chainName] : null;
      if (!chain) return sendJson(res, 400, { error: `unknown chain '${chainName.slice(0, 40)}'`, chains: Object.keys(CHAINS) });
      const raw = await readBody(req);
      // write policy: broadcasting signed transactions is open on testnets only (unless opted in)
      let isWrite = false;
      if (raw.includes('eth_send')) {
        let j; try { j = JSON.parse(raw); } catch { j = null; }
        const calls = Array.isArray(j) ? j : j ? [j] : [];
        isWrite = calls.some((c) => c && WRITE_METHODS.has(c.method));
        if (isWrite && !chain.testnet && !MAINNET_WRITES) {
          const err = (c) => ({ jsonrpc: '2.0', id: c && c.id !== undefined ? c.id : null, error: { code: -32601, message: `transaction broadcast is disabled on ${chainName} in this deployment; use chain=bsc-testnet or opbnb-testnet, or run your own mixrpc with MIXRPC_MAINNET_WRITES=1` } });
          return sendJson(res, 200, Array.isArray(j) ? calls.map(err) : err(calls[0]));
        }
      }
      const st = perChain[chainName]; st.requests++; if (isWrite) st.writes++;
      const t0 = Date.now();
      // forward the JSON-RPC body verbatim to the chosen upstream over the mixnet
      let r, text;
      await acquire();
      try {
        r = await mfetch(chain.rpc, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: raw,
          signal: AbortSignal.timeout(45000),
        });
        text = await r.text();
        rpcFails = 0; firstFailAt = 0; lastOkAt = Date.now(); hbFails = 0;
      } catch (e) {
        // never fall back to clearnet. Fail closed; if the tunnel looks dead, restart.
        // A burst of parallel failures is not proof of a dead tunnel: require
        // 5 in a row spread over at least 30 s with no success in between.
        if (!firstFailAt) firstFailAt = Date.now();
        if (++rpcFails >= 5 && Date.now() - firstFailAt > 30000) die('5 consecutive mixnet failures over 30s');
        throw e;
      } finally { release(); }
      st.lastMs = Date.now() - t0; if (r.status === 200) st.ok++;
      res.writeHead(r.status, { 'content-type': 'application/json', 'x-mixrpc-chain': chainName, 'x-mixrpc-chain-id': String(chain.chainId) });
      return res.end(text);
    }
    sendJson(res, 404, { error: 'not found' });
  } catch (e) {
    sendJson(res, 500, { error: String(e && e.message || e) });
  }
});

// Watchdog: the WASM tunnel cannot be rebuilt in-process, so on a dead tunnel
// we exit non-zero and systemd (Restart=on-failure) brings up a fresh one.
let rpcFails = 0, firstFailAt = 0;
// The single WASM tunnel degrades under parallel streams (7 at once timed out
// on 2026-12-28), so at most MAX_INFLIGHT requests ride it; the rest queue.
const MAX_INFLIGHT = Number(process.env.MIXRPC_MAX_INFLIGHT || 2);
let inflight = 0; const waiters = [];
// live WebSocket subscriptions are long-lived streams; cap them separately
const MAX_WS = Number(process.env.MIXRPC_MAX_WS || 2); let wsActive = 0;
function acquire() { if (inflight < MAX_INFLIGHT) { inflight++; return Promise.resolve(); } return new Promise((r) => waiters.push(r)); }
function release() { const w = waiters.shift(); if (w) w(); else inflight--; }
// restart reasons are kept on disk so tunnel lifetimes can be reported honestly
function logExit(why) { try { fs.appendFileSync(process.env.MIXRPC_EXIT_LOG || 'exits.log', `${new Date().toISOString()} up=${Math.round(process.uptime())}s ${why}\n`); } catch {} }
function die(why) { logExit(why); process.stderr.write(`[mixrpc] watchdog: ${why} -> exiting for restart\n`); setTimeout(() => process.exit(1), 200); }
// Heartbeat: tunnels have been seen to go silently dead (after 17 min and after
// 3.8 h on 2026-12-29) while still reporting state "connected". So when no real
// request has succeeded recently, send our own eth_blockNumber through the
// mixnet; two misses in a row -> restart, before a user ever hits the dead tunnel.
const HB_EVERY = 20000, HB_TIMEOUT = 12000;
let lastOkAt = 0, hbFails = 0, hbSent = 0, hbFailed = 0, hbBusy = false;
async function heartbeat() {
  // ticked every HB_EVERY/2; the slack keeps the real period at HB_EVERY, not 2x
  if (hbBusy || Date.now() - lastOkAt < HB_EVERY - 2000 || inflight >= MAX_INFLIGHT) return;
  hbBusy = true; hbSent++; inflight++;
  try {
    // hard timer as well: a dead tunnel may never settle the fetch promise
    let timer;
    await Promise.race([
      mfetch(BSC_RPC, { method: 'POST', headers: { 'content-type': 'application/json' },
        body: '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}', signal: AbortSignal.timeout(HB_TIMEOUT) }).then((r) => r.text()),
      new Promise((_, rej) => { timer = setTimeout(() => rej(new Error('heartbeat timeout')), HB_TIMEOUT + 1000); }),
    ]).finally(() => clearTimeout(timer));
    lastOkAt = Date.now(); hbFails = 0;
  } catch (e) {
    hbFailed++;
    if (++hbFails >= 2) die('2 consecutive heartbeat failures: ' + String(e && e.message || e).slice(0, 80));
  } finally { hbBusy = false; release(); }
}
function startWatchdog() {
  lastOkAt = Date.now();
  setInterval(() => { heartbeat().catch(() => {}); }, HB_EVERY / 2).unref();
  setInterval(async () => {
    const st = await tunnelState();
    if (st === 'failed' || st === 'shutdown') die('tunnel state ' + st);
  }, 60000).unref();
}

async function main() {
  installGuard();                 // watch for clearnet leaks from the very start
  process.stdout.write('[mixrpc] bringing up Nym tunnel...\n');
  const info = await startTunnel();
  startWatchdog();
  armGuard();   // from here on, any direct clearnet connect is a real leak
  process.stdout.write(`[mixrpc] tunnel ready in ${info.setupMs}ms  direct=${info.directIp}  exit=${info.mixExitIp}\n`);
  server.listen(PORT, HOST, () => process.stdout.write(`[mixrpc] listening http://${HOST}:${PORT}  (BSC via ${BSC_RPC})\n`));
}

async function shutdown() {
  process.stdout.write('\n[mixrpc] shutting down...\n');
  server.close();
  await stopTunnel();
  process.exit(0);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

main().catch((e) => { logExit('startup failed: ' + String(e && e.message || e).slice(0, 120)); process.stderr.write('[mixrpc] fatal ' + (e && e.stack || e) + '\n'); process.exit(1); });
