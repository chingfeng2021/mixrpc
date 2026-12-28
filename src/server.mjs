// server.mjs — the contract rajesh's demo/MCP layer talks to.
// Binds 127.0.0.1:8795 (localhost only; never exposed raw — rajesh fronts a
// rate-limited demo route in Caddy).
//
//   POST /rpc     standard BSC JSON-RPC, forwarded over the Nym mixnet, raw JSON back.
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
    if (req.method === 'POST' && req.url === '/rpc') {
      const raw = await readBody(req);
      // forward the JSON-RPC body verbatim to BSC over the mixnet
      let r, text;
      await acquire();
      try {
        r = await mfetch(BSC_RPC, {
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
      res.writeHead(r.status, { 'content-type': 'application/json' });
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
