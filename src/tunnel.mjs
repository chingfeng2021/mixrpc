// tunnel.mjs — thin wrapper over @nymproject/mix-fetch.
// Exposes: startTunnel, mfetch, mdns, status, info, mixnetFlows, stopTunnel.
// Every mfetch() call is routed through the Nym mixnet and recorded as a flow.
import { setupMixTunnel, mixFetch, disconnectMixTunnel, getTunnelState } from '@nymproject/mix-fetch';
import { mixDNS } from '@nymproject/mix-dns';
import { allowSince } from './guard.mjs';

const flows = [];              // {ts, host, status, ms}
const exitIps = new Set();
let started = false;
let startTs = 0;
let setupMs = 0;
let lastExitIp = null, lastExitCountry = null, lastLatencyMs = null;
let directIp = null, directCountry = null;

// geo lookup; viaMix=true routes the lookup through the tunnel (reveals exit),
// viaMix=false uses the plain clearnet (reveals this machine's real IP).
// Tries several free providers so a single rate-limit doesn't null the country.
const GEO_PROVIDERS = [
  { url: 'https://ipwho.is/', pick: (j) => j && j.success !== false && j.ip ? { ip: j.ip, country: j.country || null } : null },
  { url: 'https://ipapi.co/json/', pick: (j) => j && j.ip ? { ip: j.ip, country: j.country_name || j.country || null } : null },
  { url: 'https://get.geojs.io/v1/ip/geo.json', pick: (j) => j && j.ip ? { ip: j.ip, country: j.country || null } : null },
  { url: 'https://api.ipify.org?format=json', pick: (j) => j && j.ip ? { ip: j.ip, country: null } : null },
];
async function geo(viaMix) {
  for (const p of GEO_PROVIDERS) {
    try {
      const r = viaMix ? await mixFetch(p.url) : await fetch(p.url);
      if (!r.ok) continue;
      const got = p.pick(await r.json());
      if (got && got.ip) return got;
    } catch { /* try next */ }
  }
  return { ip: null, country: null };
}

export async function startTunnel() {
  if (started) return { setupMs, state: await getTunnelState(), reused: true };
  // record the real (clearnet) identity first, for the side-by-side comparison
  const d = await geo(false);
  directIp = d.ip; directCountry = d.country;

  const t = Date.now();
  await setupMixTunnel();
  setupMs = Date.now() - t;
  allowSince(t);   // topology API + entry gateway dialled during setup = Nym infrastructure
  started = true; startTs = Date.now();

  // probe the exit through the tunnel
  const t2 = performance.now();
  const e = await geo(true);
  lastLatencyMs = Math.round(performance.now() - t2);
  lastExitIp = e.ip; lastExitCountry = e.country;
  if (e.ip) exitIps.add(e.ip);
  flows.push({ ts: Date.now(), host: 'ipapi.co', status: 200, ms: lastLatencyMs });

  return { setupMs, state: await getTunnelState(), directIp, mixExitIp: lastExitIp };
}

export async function mfetch(url, opts) {
  if (!started) throw new Error('tunnel not started');
  const t = performance.now();
  const r = await mixFetch(url, opts);
  const ms = Math.round(performance.now() - t);
  lastLatencyMs = ms;
  let host; try { host = new URL(url).host; } catch { host = String(url).slice(0, 80); }
  flows.push({ ts: Date.now(), host, status: r.status, ms });
  return r;
}

export async function mdns(name) { return mixDNS(name); }

// re-sample the exit; different reconnects can land on different exit gateways,
// which grows distinctExitIps (coverage evidence).
export async function sampleExit() {
  const t = performance.now();
  const e = await geo(true);
  lastLatencyMs = Math.round(performance.now() - t);
  if (e.ip) { lastExitIp = e.ip; lastExitCountry = e.country; exitIps.add(e.ip); }
  flows.push({ ts: Date.now(), host: 'ipapi.co', status: 200, ms: lastLatencyMs });
  return { ip: lastExitIp, country: lastExitCountry };
}

export async function status() {
  return {
    v: 1,
    directIp, directCountry,
    mixExitIp: lastExitIp, mixExitCountry: lastExitCountry,
    lastLatencyMs,
    distinctExitIps: exitIps.size,
    flows: flows.length,
    tunnelUptimeSec: started ? Math.round((Date.now() - startTs) / 1000) : 0,
  };
}

export async function tunnelState() { try { return (await getTunnelState()).state; } catch { return 'unknown'; } }

export function mixnetFlows() { return flows.slice(); }

export const info = {
  get started() { return started; },
  get setupMs() { return setupMs; },
  get exitIps() { return [...exitIps]; },
};

export async function stopTunnel() {
  if (!started) return;
  try { await disconnectMixTunnel(); } finally { started = false; }
}
