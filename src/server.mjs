// server.mjs — the contract rajesh's demo/MCP layer talks to.
// Binds 127.0.0.1:8795 (localhost only; never exposed raw — rajesh fronts a
// rate-limited demo route in Caddy).
//
//   POST /rpc     standard BSC JSON-RPC, forwarded over the Nym mixnet, raw JSON back.
//   GET  /status  fixed-shape telemetry for the demo page (v:1).
//   GET  /healthz liveness.
import http from 'node:http';
import { startTunnel, mfetch, status, stopTunnel, tunnelState } from './tunnel.mjs';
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
      return sendJson(res, 200, { ...s, guard: { connects: g.connects.length, leaks: g.violations.length, clean: g.clean, selfTests: g.selfTests, clearnetHosts: g.hosts, clearnetAfterArm: [...new Set(g.appConnects.map((c) => c.host))] } });
    }
    if (req.method === 'GET' && req.url === '/leaktest') {
      // on-demand proof that bypass detection works: one deliberate clearnet
      // request, which the guard must catch. Does not count as an app leak.
      const t = await leakSelfTest();
      const g = guard();
      return sendJson(res, 200, { v: 1, ...t, appLeaks: g.violations.length, clean: g.clean });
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
        rpcFails = 0; firstFailAt = 0;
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
function acquire() { if (inflight < MAX_INFLIGHT) { inflight++; return Promise.resolve(); } return new Promise((r) => waiters.push(r)); }
function release() { const w = waiters.shift(); if (w) w(); else inflight--; }
function die(why) { process.stderr.write(`[mixrpc] watchdog: ${why} -> exiting for restart\n`); setTimeout(() => process.exit(1), 200); }
function startWatchdog() {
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

main().catch((e) => { process.stderr.write('[mixrpc] fatal ' + (e && e.stack || e) + '\n'); process.exit(1); });
