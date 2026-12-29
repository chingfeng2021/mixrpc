// route_probe.mjs — one fresh tunnel, measured. Prints one JSON line.
// Each process = one independent mixnet session (new client, new route/exit pick).
import { installGuard, armGuard, guard } from '../src/guard.mjs';
import { startTunnel, mfetch, mdns, mheads, stopTunnel } from '../src/tunnel.mjs';
const BSC = process.env.BSC_RPC || 'https://bsc-dataseed.bnbchain.org';
const OPBNB = process.env.OPBNB_RPC || 'https://opbnb-mainnet-rpc.bnbchain.org';
const TBSC = process.env.BSC_TESTNET_RPC || 'https://bsc-testnet-dataseed.bnbchain.org';
const GF = process.env.GREENFIELD_API || 'https://greenfield-chain.bnbchain.org';
// a real, correctly signed BSC-testnet transaction from a fresh throwaway key. The key holds
// no tBNB, so the node decodes + validates it and answers "insufficient funds": this measures
// the write path (eth_sendRawTransaction over the mixnet) without needing a faucet.
import { Wallet } from 'ethers';
const signedTx = async () => { const w = Wallet.createRandom(); return w.signTransaction({ chainId: 97, nonce: 0, to: w.address, value: 0, gasLimit: 21000, gasPrice: 1000000000n, type: 0 }); };
const CAKE = '0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82';
const rpc = (m, p = []) => JSON.stringify({ jsonrpc: '2.0', id: 1, method: m, params: p });
const post = (body) => ({ method: 'POST', headers: { 'content-type': 'application/json' }, body });
const FLOWS = [
  { name: 'rpc_blockNumber', kind: 'https-post', run: (f) => f(BSC, post(rpc('eth_blockNumber'))) },
  { name: 'rpc_eth_call', kind: 'https-post', run: (f) => f(BSC, post(rpc('eth_call', [{ to: CAKE, data: '0x18160ddd' }, 'latest']))) },
  { name: 'rpc_getBalance', kind: 'https-post', run: (f) => f(BSC, post(rpc('eth_getBalance', [CAKE, 'latest']))) },
  { name: 'opbnb_blockNumber', kind: 'https-post', run: (f) => f(OPBNB, post(rpc('eth_blockNumber'))) },
  { name: 'testnet_sendRawTx', kind: 'https-post', run: async (f) => f(TBSC, post(rpc('eth_sendRawTransaction', [await signedTx()]))) },
  { name: 'greenfield_latest', kind: 'https-get', run: (f) => f(GF + '/cosmos/base/tendermint/v1beta1/blocks/latest') },
  { name: 'https_get', kind: 'https-get', run: (f) => f('https://api.ipify.org?format=json') },
];
async function timed(fn) {
  const t = performance.now();
  try { const r = await fn(); const ok = r && typeof r.status === 'number' ? r.status === 200 : !!r;
    let sample = null; if (r && r.text) sample = (await r.text()).replace(/^\{"jsonrpc":"2.0","id":1,/, '{').slice(0, 80); else sample = String(r).slice(0, 80);
    return { ok, ms: Math.round(performance.now() - t), sample };
  } catch (e) { return { ok: false, ms: Math.round(performance.now() - t), err: String(e && e.message || e).slice(0, 120) }; }
}
const out = { ts: new Date().toISOString(), direct: {}, mix: {} };
installGuard();
for (const fl of FLOWS) out.direct[fl.name] = await timed(() => fl.run(fetch));
const wssSlim = (r) => ({ ok: r.ok, openMs: r.openMs, firstHeadMs: r.firstHeadMs, heads: r.heads.length, totalMs: r.totalMs, firstBlock: r.heads[0]?.number, err: r.error });
try { out.direct.wss_newHeads = wssSlim(await mheads({ n: 5, windowMs: 20000, WS: WebSocket })); } catch (e) { out.direct.wss_newHeads = { ok: false, err: String(e.message || e).slice(0, 120) }; }
try {
  const info = await startTunnel();
  armGuard();
  Object.assign(out, { setupMs: info.setupMs, directIp: info.directIp, exitIp: info.mixExitIp });
  const { status } = await import('../src/tunnel.mjs');
  const s = await status(); out.directCountry = s.directCountry; out.exitCountry = s.mixExitCountry; out.exitProbeMs = s.lastLatencyMs;
  const REPS = Number(process.env.REPS || 3);
  for (const fl of FLOWS) { out.mix[fl.name] = []; for (let i = 0; i < REPS; i++) out.mix[fl.name].push(await timed(() => fl.run(mfetch))); }
  out.mix.dns = []; for (const h of ['bsc-dataseed.bnbchain.org', 'bscscan.com', 'pancakeswap.finance']) out.mix.dns.push({ host: h, ...(await timed(() => mdns(h))) });
  try { out.mix.wss_newHeads = [wssSlim(await mheads({ n: 5, windowMs: 30000 }))]; } catch (e) { out.mix.wss_newHeads = [{ ok: false, err: String(e.message || e).slice(0, 120) }]; }
  const g = guard(); out.guard = { appConnects: g.appConnects.length, leaks: g.violations.length, clean: g.clean };
} catch (e) { out.fatal = String(e && e.message || e).slice(0, 200); }
out.rssMB = process.memoryUsage().rss / 1e6 | 0;
process.stdout.write(JSON.stringify(out) + '\n');
try { await Promise.race([stopTunnel(), new Promise((r) => setTimeout(r, 5000))]); } catch {}
process.exit(0);
