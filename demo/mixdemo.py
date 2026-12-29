"""Public demo layer for mixrpc (HackQuest BNB Privacy Hackathon, Nym track).

mixrpc (sub's service, 127.0.0.1:8795) is a BSC JSON-RPC endpoint whose traffic leaves this
machine inside the Nym mixnet. It is never exposed raw. This module is the only public face:

  GET  /t/mixrpc/           landing page (server-rendered, no scripts)
  GET  /t/mixrpc/run        one-click live demo, HTML
  GET  /t/mixrpc/run.json   same result as JSON
  POST /t/mixrpc/mcp        MCP server (JSON responses) with read-only BNB Chain tools

Only a fixed whitelist of read-only RPC methods is ever forwarded. Per-IP daily caps, a global
daily cap, and a short cache on the demo run keep it from being used as an open proxy.
"""
from __future__ import annotations

import asyncio
import html
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response

HERE = Path(__file__).resolve().parent
MIX = "http://127.0.0.1:8795"
REPORT = Path("/home/habitat/habitat/world/publish/mixrpc-routing.json")
BASE = "https://fireflyai.xyz/t/mixrpc"
REPO = "https://github.com/chingfeng2021/mixrpc"

CAKE = "0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82"
WBNB = "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c"
PAIR = "0x0eD7e52944161450477ee417DE9Cd3a859b14fD0"   # PancakeSwap v2 CAKE/WBNB
WALLET = "0xF977814e90dA44bFA03b6295A0616a897441aceC"  # a well-known exchange wallet

RUN_DAILY = 40        # demo runs per IP per UTC day
MCP_DAILY = 300       # MCP requests per IP per UTC day
GLOBAL_DAILY = 20000  # RPC calls forwarded per UTC day, everyone together
RUN_CACHE = 15        # seconds a demo result is reused

router = APIRouter()
_http: httpx.AsyncClient | None = None
_seen: dict[str, int] = {}
_day = ""
_fwd = 0
_run_lock = asyncio.Lock()
_rpc_sem = asyncio.Semaphore(2)
_last_run: tuple[float, dict] | None = None
_ADDR = re.compile(r"^0x[0-9a-fA-F]{40}$")
CHAINS = {"bsc": (56, "BNB Smart Chain mainnet"), "opbnb": (204, "opBNB mainnet"),
          "bsc-testnet": (97, "BNB Smart Chain testnet"), "opbnb-testnet": (5611, "opBNB testnet")}
TESTNETS = ("bsc-testnet", "opbnb-testnet")
_READS = ("eth_blockNumber", "eth_call", "eth_getBalance", "eth_gasPrice", "eth_chainId",
          "eth_getBlockByNumber", "eth_getTransactionCount", "eth_getTransactionReceipt")
WRITES_DAILY = 500    # signed testnet transactions relayed per UTC day, everyone together
TX_EVERY = 600        # the demo page broadcasts its own testnet transaction at most this often (seconds)
KEYFILE = Path("/home/habitat/habitat/world/home/.secrets/x402_test_buyer.json")   # throwaway demo wallet, testnet use only
_writes = 0
_last_tx: tuple[float, dict] | None = None


def _client() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(timeout=40)
    return _http


def _ip(request: Request) -> str:
    return (request.headers.get("x-forwarded-for") or "").split(",")[0].strip() or (request.client.host if request.client else "?")


def _allow(request: Request, kind: str, cap: int) -> bool:
    """Per-IP daily counter, in memory only."""
    global _day, _fwd, _writes
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if day != _day:
        _day = day
        _seen.clear()
        _fwd = 0
        _writes = 0
    k = f"{kind}:{_ip(request)}"
    _seen[k] = _seen.get(k, 0) + 1
    return _seen[k] <= cap


def _log(request: Request, what: str, status: int) -> None:
    ua = (request.headers.get("user-agent") or "")[:40].replace(" ", "_")
    try:
        with open(HERE / "mixdemo.log", "a") as f:   # time, action, status, UA prefix. No IPs.
            f.write(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {what} {status} {ua}\n")
    except OSError:
        pass


class MixError(Exception):
    pass


def _note(msg: str) -> None:
    try:
        with open(Path.home() / "tools-api" / "mixdemo.err", "a") as f:
            f.write(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}\n")
    except OSError:
        pass


async def rpc(method: str, params: list, chain: str = "bsc") -> tuple[object, int]:
    """One JSON-RPC call through the mixnet. Reads on any chain; signed-transaction broadcast on testnets only. Returns (result, ms)."""
    global _fwd, _writes
    if chain not in CHAINS:
        raise MixError("unknown chain; use one of: " + ", ".join(CHAINS))
    write = method == "eth_sendRawTransaction"
    if write:
        if chain not in TESTNETS:
            raise MixError("signed transactions are relayed on testnets only (bsc-testnet, opbnb-testnet)")
        if _writes >= WRITES_DAILY:
            raise MixError("daily testnet relay budget used up, try again tomorrow (UTC)")
        _writes += 1
    elif method not in _READS:
        raise MixError("method not allowed")
    if _fwd >= GLOBAL_DAILY:
        raise MixError("daily demo budget used up, try again tomorrow (UTC)")
    _fwd += 1
    for attempt in ((1,) if write else (1, 2)):   # one retry: the tunnel occasionally drops a single request; still never a clearnet fallback
        try:
            async with _rpc_sem:   # the tunnel handles calls best a couple at a time
                t = time.monotonic()
                r = await _client().post(MIX + "/rpc?chain=" + chain, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=15)
        except httpx.HTTPError as e:
            if attempt == 1 and not write and time.monotonic() - t < 3:   # quick failure: retry; a timeout: do not make the caller wait twice
                await asyncio.sleep(1.5)
                continue
            raise MixError(f"mixrpc unreachable ({type(e).__name__})")
        ms = int((time.monotonic() - t) * 1000)
        if r.status_code == 200:
            break
        _note(f"rpc {method} -> {r.status_code} {r.text[:160]!r} attempt {attempt}")
        if attempt == 1:
            await asyncio.sleep(1.5)
    if r.status_code != 200:
        raise MixError("mixnet tunnel is restarting (fails closed, never falls back to clearnet); retry in ~15 s")
    j = r.json()
    if "error" in j:
        raise MixError(f"node error: {str(j['error'].get('message', j['error']))[:200]}")
    return j.get("result"), ms


async def _get(path: str, timeout: float = 30) -> dict:
    try:
        r = await _client().get(MIX + path, timeout=timeout)
        return r.json() if r.status_code == 200 else {}
    except (httpx.HTTPError, ValueError):
        return {}


async def gf(path: str) -> tuple[dict, int]:
    """One BNB Greenfield read through the mixnet. Returns (data, ms)."""
    global _fwd
    if _fwd >= GLOBAL_DAILY:
        raise MixError("daily demo budget used up, try again tomorrow (UTC)")
    _fwd += 1
    try:
        async with _rpc_sem:
            r = await _client().get(MIX + "/greenfield/" + path, timeout=30)
    except httpx.HTTPError as e:
        raise MixError(f"mixrpc unreachable ({type(e).__name__})")
    if r.status_code != 200:
        raise MixError(f"Greenfield read failed (HTTP {r.status_code}); the tunnel may be restarting, retry in ~15 s")
    j = r.json()
    return j.get("data") or {}, int(j.get("ms") or 0)


async def testnet_tx() -> dict:
    """Sign a 0-value self-transfer on BSC testnet with the demo wallet and broadcast it through the mixnet."""
    global _last_tx
    if _last_tx and time.time() - _last_tx[0] < (TX_EVERY if _last_tx[1].get("accepted") else 60):
        return {**_last_tx[1], "reused": True}
    from eth_account import Account
    acct = Account.from_key(json.loads(KEYFILE.read_text())["private_key"])
    ch = "bsc-testnet"
    (nonce, _), (gp, _), (bal, _) = await asyncio.gather(
        rpc("eth_getTransactionCount", [acct.address, "pending"], ch), rpc("eth_gasPrice", [], ch), rpc("eth_getBalance", [acct.address, "latest"], ch))
    signed = acct.sign_transaction({"nonce": int(nonce, 16), "gasPrice": int(gp, 16), "gas": 21000, "to": acct.address,
                                    "value": 0, "data": b"", "chainId": CHAINS[ch][0]})
    h = signed.raw_transaction.hex()
    th = signed.hash.hex()
    out = {"chain": ch, "chainId": CHAINS[ch][0], "from": acct.address, "nonce": int(nonce, 16), "gasPriceGwei": int(gp, 16) / 1e9,
           "walletBalanceTBNB": _units(bal), "txHash": th if th.startswith("0x") else "0x" + th, "reused": False}
    try:
        res, ms = await rpc("eth_sendRawTransaction", [h if h.startswith("0x") else "0x" + h], ch)
        out.update(accepted=True, txHash=res, ms=ms, explorer=f"https://testnet.bscscan.com/tx/{res}")
    except MixError as e:
        out.update(accepted=False, ms=None, nodeReply=str(e))
    _last_tx = (time.time(), out)
    return out


def _call(to: str, data: str) -> list:
    return [{"to": to, "data": data}, "latest"]


def _abi_string(hx: str) -> str:
    b = bytes.fromhex(hx[2:])
    if len(b) >= 96:
        n = int.from_bytes(b[32:64], "big")
        return b[64:64 + n].decode("utf-8", "replace")
    return b.rstrip(b"\0").decode("utf-8", "replace")


def _units(hx: str, dec: int = 18) -> float:
    return int(hx, 16) / 10 ** dec


def _pad(addr: str) -> str:
    return addr[2:].lower().rjust(64, "0")


async def run_demo() -> dict:
    global _last_run
    async with _run_lock:
        if _last_run and time.time() - _last_run[0] < RUN_CACHE:
            return {**_last_run[1], "cached": True}
        t0 = time.time()
        before = await _get("/status", timeout=5)
        for _ in range(6):   # tunnel restarting (fresh exit in ~10 s): wait for it rather than show a page of errors
            if before.get("mixExitIp"):
                break
            await asyncio.sleep(4)
            before = await _get("/status", timeout=5)
        steps: list[dict] = []

        async def step(label: str, method: str, params: list, show):
            try:
                res, ms = await rpc(method, params)
                steps.append({"label": label, "method": method, "ok": True, "ms": ms, "raw": res if isinstance(res, str) else None,
                              "value": show(res)})
                return res
            except (MixError, ValueError, TypeError) as e:
                steps.append({"label": label, "method": method, "ok": False, "ms": None, "raw": None, "value": str(e)})
                return None

        first = await step("Chain id", "eth_chainId", [], lambda r: f"{int(r, 16)} (BNB Smart Chain mainnet)")
        if first is None:   # tunnel is down or restarting: say so quickly instead of queueing six more timeouts
            st = await _get("/status", timeout=5)
            return {"v": 1, "ranAt": datetime.now(timezone.utc).isoformat(timespec="seconds"), "tookMs": int((time.time() - t0) * 1000),
                    "cached": False, "origin": {"ip": st.get("directIp") or before.get("directIp"), "country": st.get("directCountry") or before.get("directCountry")},
                    "mixExit": {"ip": None, "country": None}, "tunnelUptimeSec": None, "steps": steps, "allOk": False,
                    "guard": st.get("guard") or before.get("guard") or {}, "leaktest": None, "tunnelUp": False}
        extras: list[dict] = []

        async def extra(label: str, how: str, coro, show):
            try:
                res, ms = await coro
                extras.append({"label": label, "method": how, "ok": True, "ms": ms, **show(res)})
            except (MixError, ValueError, TypeError, KeyError, OSError) as e:
                extras.append({"label": label, "method": how, "ok": False, "ms": None, "value": str(e)[:240]})

        async def _tx():
            d = await testnet_tx()
            return d, d.get("ms")

        def _txshow(d):
            if d.get("accepted"):
                return {"value": f"accepted by the testnet node — tx {d['txHash']}" + (" (sent a few minutes ago; the page broadcasts at most one per 10 min)" if d.get("reused") else ""),
                        "link": d.get("explorer"), "tx": d}
            return {"ok": None, "tx": d, "value": "signed transaction travelled through the mixnet and was decoded by the testnet node, which answered: "
                    + str(d.get("nodeReply"))[:160] + f" — demo wallet {d['from']} holds {d['walletBalanceTBNB']:g} tBNB"}

        res = await asyncio.gather(
            extra("opBNB mainnet (L2): latest block", "eth_blockNumber · chain=opbnb", rpc("eth_blockNumber", [], "opbnb"),
                  lambda r: {"value": f"{int(r, 16):,} (chain id 204)"}),
            extra("BNB Greenfield mainnet: chain head", "GET /greenfield/latest", gf("latest"),
                  lambda r: {"value": f"{r['chainId']} · height {int(r['height']):,}"}),
            extra("BNB Greenfield: bucket \"bnb\" metadata", "GET /greenfield/bucket/bnb", gf("bucket/bnb"),
                  lambda r: {"value": "owner {} · {} · id {}".format(r["bucket_info"]["owner"], r["bucket_info"]["visibility"].replace("VISIBILITY_TYPE_", "").lower(), r["bucket_info"]["id"])}),
            extra("BSC testnet: sign and broadcast a transaction (0-value self-transfer)", "eth_sendRawTransaction · chain=bsc-testnet", _tx(), _txshow),
            step("Latest block", "eth_blockNumber", [], lambda r: f"{int(r, 16):,}"),
            step("Gas price", "eth_gasPrice", [], lambda r: f"{int(r, 16) / 1e9:g} gwei"),
            step("BEP-20 read: CAKE.symbol()", "eth_call", _call(CAKE, "0x95d89b41"), _abi_string),
            step("BEP-20 read: CAKE.totalSupply()", "eth_call", _call(CAKE, "0x18160ddd"), lambda r: f"{_units(r):,.0f} CAKE"),
            step("Native balance of a public exchange wallet", "eth_getBalance", [WALLET, "latest"], lambda r: f"{_units(r):,.2f} BNB"),
            step("PancakeSwap v2 CAKE/WBNB pair: getReserves()", "eth_call", _call(PAIR, "0x0902f1ac"),
                 lambda r: "{:,.0f} CAKE / {:,.0f} WBNB  →  1 CAKE ≈ {:.6f} BNB".format(
                     int(r[2:66], 16) / 1e18, int(r[66:130], 16) / 1e18, int(r[66:130], 16) / max(1, int(r[2:66], 16)))),
        )
        leak = await _get("/leaktest")
        after = await _get("/status")
        out = {
            "v": 1,
            "ranAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "tookMs": int((time.time() - t0) * 1000),
            "cached": False,
            "origin": {"ip": after.get("directIp") or before.get("directIp"), "country": after.get("directCountry") or before.get("directCountry")},
            "mixExit": {"ip": after.get("mixExitIp"), "country": after.get("mixExitCountry")},
            "tunnelUptimeSec": after.get("tunnelUptimeSec"),
            "heartbeat": after.get("heartbeat"),
            "steps": steps,
            "extras": extras,
            "allOk": bool(steps) and all(s["ok"] for s in steps),
            "guard": after.get("guard") or {},
            "leaktest": {k: leak.get(k) for k in ("attempted", "detected", "detectedConnects", "appLeaks", "clean")} if leak else None,
            "tunnelUp": bool(after),
        }
        _last_run = (time.time(), out)
        return out


# ------------------------------------------------------------------ HTML
CSS = """
:root{color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;background:#0b0e14;color:#d7dce5;font:16px/1.55 system-ui,-apple-system,Segoe UI,Roboto,sans-serif}
main{max-width:860px;margin:0 auto;padding:28px 18px 60px}
h1{font-size:30px;line-height:1.2;margin:.2em 0 .3em;color:#fff}
h2{font-size:20px;margin:1.8em 0 .5em;color:#fff}
p{margin:.6em 0}
a{color:#f0b90b}
.sub{color:#9aa4b5;font-size:17px}
.tag{display:inline-block;font-size:12px;letter-spacing:.06em;text-transform:uppercase;color:#f0b90b;border:1px solid #f0b90b55;border-radius:99px;padding:2px 10px}
.btn{display:inline-block;background:#f0b90b;color:#111;font-weight:700;padding:13px 22px;border-radius:10px;text-decoration:none;font-size:17px;margin:10px 10px 4px 0}
.btn.ghost{background:transparent;color:#f0b90b;border:1px solid #f0b90b88;font-weight:600}
.card{background:#131824;border:1px solid #232b3b;border-radius:12px;padding:16px 18px;margin:14px 0}
.row{display:flex;gap:14px;flex-wrap:wrap}
.row .card{flex:1 1 240px;margin:0}
.k{color:#8a94a6;font-size:13px;text-transform:uppercase;letter-spacing:.05em}
.big{font-size:22px;color:#fff;font-weight:700;font-family:ui-monospace,Menlo,Consolas,monospace;word-break:break-all}
.ok{color:#3ddc97}.bad{color:#ff6b6b}.dim{color:#8a94a6}
table{width:100%;border-collapse:collapse;font-size:14.5px}
td,th{padding:8px 8px;border-bottom:1px solid #232b3b;text-align:left;vertical-align:top}
th{color:#8a94a6;font-weight:600;font-size:13px}
td.n{text-align:right;font-family:ui-monospace,Menlo,Consolas,monospace;white-space:nowrap}
code,pre{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:13.5px}
pre{background:#0f131c;border:1px solid #232b3b;border-radius:10px;padding:12px 14px;overflow:auto}
.arrow{font-size:26px;align-self:center;color:#f0b90b}
footer{margin-top:40px;color:#8a94a6;font-size:13.5px}
"""


def _doc(title: str, body: str, refresh: str = "") -> HTMLResponse:
    page = (f'<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
            f'<title>{html.escape(title)}</title><meta name="description" content="A BNB Smart Chain JSON-RPC endpoint and MCP server '
            f'whose traffic is routed through the Nym mixnet. Live one-click demo with measured routing evidence.">'
            f'<link rel="icon" href="/favicon.svg">{refresh}<style>{CSS}</style></head><body><main>{body}'
            f'<footer>mixrpc · built for the HackQuest BNB Privacy Hackathon (Nym track) · read-only demo, rate limited · '
            f'<a href="{BASE}/">home</a> · <a href="{BASE}/run.json">JSON</a> · <a href="{REPO}">source</a></footer></main></body></html>')
    return HTMLResponse(page, headers={
        "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; img-src 'self'; media-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"})


def _report() -> dict:
    try:
        return json.loads(REPORT.read_text())
    except (OSError, ValueError):
        return {}


def _e(x) -> str:
    return html.escape(str(x if x is not None else "—"))


@router.get("/t/mixrpc")
@router.get("/t/mixrpc/")
async def landing(request: Request):
    _log(request, "landing", 200)
    st = await _get("/status", timeout=8)
    rp = _report()
    live = (f'<span class="ok">● tunnel up</span> · exit <b>{_e(st.get("mixExitIp"))}</b> ({_e(st.get("mixExitCountry"))}) · '
            f'guard leaks <b>{_e((st.get("guard") or {}).get("leaks"))}</b>') if st else '<span class="bad">● tunnel restarting — retry in ~15 s</span>'
    flows = "".join(
        f'<tr><td>{_e(f["flow"])}</td><td class="n">{f["ok"]}/{f["n"]}</td><td class="n">{_e(f.get("directMed"))}</td>'
        f'<td class="n">{_e(f.get("coldMed"))}</td><td class="n">{_e(f.get("warmMed"))}</td><td class="n">{_e(f.get("warmP90"))}</td></tr>'
        for f in rp.get("flows", []))
    countries = ", ".join(f"{_e(k)}{' ×' + str(v) if v > 1 else ''}" for k, v in (rp.get("countries") or {}).items())
    report_html = (f"""
<h2>Measured routing report</h2>
<p class="dim">Every number is measured on this server, not estimated. Window {_e((rp.get("window") or ["",""])[0][:16])}Z → {_e((rp.get("window") or ["",""])[1][11:16])}Z.</p>
<div class="row">
<div class="card"><div class="k">Requests through the mixnet</div><div class="big">{_e(rp.get("requestsOk"))} / {_e(rp.get("requests"))}</div></div>
<div class="card"><div class="k">Distinct exit IPs / countries</div><div class="big">{_e(rp.get("distinctExitIps"))} / {_e(rp.get("distinctExitCountries"))}</div></div>
<div class="card"><div class="k">Clearnet leaks</div><div class="big ok">{_e(rp.get("guardLeaks"))}</div></div>
</div>
<div class="card"><table><tr><th>Flow</th><th>ok</th><th>direct ms</th><th>mix cold ms</th><th>mix warm ms</th><th>warm p90</th></tr>{flows}</table>
<p class="dim">{_e(rp.get("sessions"))} independent mixnet sessions, each with a fresh client identity. Exit countries: {countries}.
In {_e(rp.get("exitEqualsDirect"))} sessions did the exit IP equal the real IP. Tunnel setup: median {_e((rp.get("setupMs") or {}).get("median"))} ms.</p></div>
""" if rp else "")
    body = f"""
<span class="tag">BNB Chain × Nym mixnet</span>
<h1>mixrpc — a private RPC endpoint for BNB Chain agents</h1>
<p class="sub">Every JSON-RPC call leaves our server inside the <b>Nym mixnet</b>. The BSC node sees a mixnet exit IP, never the caller's.
A bypass guard proves no request slipped out over the clearnet. Works with ethers, web3, or any AI agent through MCP.</p>
<p><a class="btn" href="{BASE}/run">▶ Run the live demo</a><a class="btn ghost" href="{BASE}/heads">Live blocks (WebSocket over mixnet)</a><a class="btn ghost" href="{BASE}/video">Watch the 2-min video</a><a class="btn ghost" href="#mcp">Use it from an AI agent (MCP)</a><a class="btn ghost" href="{REPO}">Source on GitHub</a></p>
<p class="dim">The demo takes 3–10 seconds: that is the mixnet's latency cost, not a hang. {live}</p>

<h2>What the demo does, live, on mainnet</h2>
<div class="card"><table>
<tr><td>1</td><td>Shows this server's <b>real IP</b> and the <b>mixnet exit IP</b> that BNB Chain actually sees.</td></tr>
<tr><td>2</td><td>Sends 7 real read calls to BNB Smart Chain mainnet through the mixnet: chain id, latest block, gas price,
a BEP-20 read (CAKE symbol and total supply), a wallet's BNB balance, and PancakeSwap pair reserves.</td></tr>
<tr><td>+</td><td>Goes beyond BSC mainnet through the same tunnel: reads <b>opBNB</b> and <b>BNB Greenfield</b>, and signs and broadcasts a transaction on <b>BSC testnet</b>.</td></tr>
<tr><td>3</td><td>Reads the <b>bypass guard</b>: how many app connections went to the clearnet since the tunnel armed (must be 0).</td></tr>
<tr><td>+</td><td><a href="{BASE}/heads">Live blocks</a>: a WebSocket <code>newHeads</code> subscription opened inside the mixnet — streaming, not just request/response.</td></tr>
<tr><td>4</td><td>Runs a <b>leak test</b>: makes one deliberate direct connection and shows the guard catching it.</td></tr>
</table></div>
{report_html}
<h2 id="mcp">MCP server — private BNB Chain access for AI agents</h2>
<p>An agent that queries a chain reveals what it is interested in, and from where. This MCP server gives Claude, Cursor or any MCP client
access to BNB Smart Chain, opBNB and BNB Greenfield (reads) plus signed-transaction relay on testnets, where the RPC provider only ever sees a mixnet exit. Every tool result carries the routing evidence.</p>
<pre>{{
  "mcpServers": {{
    "bnb-private-rpc": {{ "type": "http", "url": "{BASE}/mcp" }}
  }}
}}</pre>
<div class="card"><table><tr><th>Tool</th><th>What it does</th></tr>
{"".join(f"<tr><td><code>{_e(t['name'])}</code></td><td>{_e(t['description'])}</td></tr>" for t in TOOLS)}
</table></div>
<p class="dim">Try it without a client:</p>
<pre>curl -s {BASE}/mcp -H 'content-type: application/json' \\
  -d '{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"bnb_token_info","arguments":{{"token":"{CAKE}"}}}}}}'</pre>

<h2>How it works</h2>
<div class="card"><pre>agent / dApp ──▶ MCP or JSON-RPC ──▶ mixrpc ──▶ Nym mixnet (entry → 3 mix layers → exit) ──▶ BSC node
                                      │
                                      └─ guard: hooks every outbound TCP connect; anything not going
                                         to the mixnet after the tunnel arms is counted as a leak</pre>
<p>The tunnel is <code>@nymproject/mix-fetch</code>. DNS is resolved inside the mixnet too. If the tunnel dies the endpoint
<b>fails closed</b> (HTTP 500) and restarts with a fresh identity; it never falls back to a direct connection.</p></div>
"""
    return _doc("mixrpc — private BNB Chain RPC over the Nym mixnet", body)


def _limited(request: Request, what: str):
    _log(request, what, 429)
    return JSONResponse({"error": "rate_limited", "message": "Demo limit reached for today (UTC). Come back tomorrow."}, status_code=429)


@router.get("/t/mixrpc/run.json")
async def run_json(request: Request):
    if not _allow(request, "run", RUN_DAILY):
        return _limited(request, "run.json")
    out = await run_demo()
    _log(request, "run.json", 200 if out["allOk"] else 503)
    return JSONResponse(out, headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"})

_heads_cache: dict = {"t": 0.0, "v": None}


async def _heads() -> dict:
    """Subscribe to BSC newHeads over a WebSocket that runs inside the mixnet; cached 10 s."""
    now = time.time()
    if _heads_cache["v"] and now - _heads_cache["t"] < 10:
        return _heads_cache["v"]
    async with _rpc_sem:
        out = await _get("/heads?n=3", timeout=40)
    if out.get("ok"):
        _heads_cache.update(t=now, v=out)
    return out


@router.get("/t/mixrpc/heads.json")
async def heads_json(request: Request):
    if not _allow(request, "run", RUN_DAILY):
        return _limited(request, "heads.json")
    out = await _heads()
    _log(request, "heads.json", 200 if out.get("ok") else 503)
    return JSONResponse(out or {"ok": False, "error": "tunnel_restarting"}, status_code=200 if out.get("ok") else 503,
                        headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"})


@router.get("/t/mixrpc/heads")
async def heads_html(request: Request):
    if not _allow(request, "run", RUN_DAILY):
        return _limited(request, "heads")
    out = await _heads()
    ok = bool(out.get("ok"))
    _log(request, "heads", 200 if ok else 503)
    if not ok:
        return _doc("mixrpc — live blocks over the mixnet", f"""
<h1>Live blocks over the mixnet</h1>
<p><span class="bad">● the mixnet tunnel is restarting</span> — this page reloads by itself in 15 s. It never falls back to a direct connection.</p>
<p><a class="btn ghost" href="{BASE}/">Back</a></p>""", refresh='<meta http-equiv="refresh" content="15">')
    rows = "".join(
        f'<tr><td class="n">{_e(h.get("number"))}</td><td><code>{_e(str(h.get("hash"))[:18])}…</code></td>'
        f'<td class="n">{_e(h.get("timestamp"))}</td><td class="n">{_e(h.get("ms"))}</td></tr>' for h in out.get("heads", []))
    return _doc("mixrpc — live blocks over the mixnet", f"""
<span class="tag">WebSocket subscription · through the Nym mixnet</span>
<h1>Live BNB Smart Chain blocks, streamed over the mixnet</h1>
<p class="sub">Not polling: this opened a <b>wss://</b> connection <i>inside</i> the mixnet, sent <code>eth_subscribe("newHeads")</code>,
and waited for the node to push new blocks. The node saw a mixnet exit, not this server.</p>
<div class="row">
<div class="card"><div class="k">WebSocket open (via mixnet)</div><div class="big">{_e(out.get("openMs"))} ms</div></div>
<div class="card"><div class="k">Subscribed</div><div class="big">{_e(out.get("subscribedMs"))} ms</div></div>
<div class="card"><div class="k">First block pushed</div><div class="big">{_e(out.get("firstHeadMs"))} ms</div></div>
</div>
<div class="card"><table><tr><th>Block</th><th>Hash</th><th>Block timestamp</th><th>arrived after (ms)</th></tr>{rows}</table>
<p class="dim">Endpoint {_e(out.get("url"))} · transport {_e(out.get("transport"))} · via {_e(out.get("via"))} · total {_e(out.get("totalMs"))} ms. Reload for fresh blocks (cached 10 s).</p></div>
<p><a class="btn" href="{BASE}/heads">↻ Subscribe again</a><a class="btn ghost" href="{BASE}/run">Run the full demo</a><a class="btn ghost" href="{BASE}/heads.json">JSON</a><a class="btn ghost" href="{BASE}/">Back</a></p>
""")


VIDEO = Path.home() / "tools-api" / "mixrpc-pitch.webm"


@router.get("/t/mixrpc/pitch.webm")
async def pitch_file(request: Request):
    if not VIDEO.exists():
        return JSONResponse({"error": "not_found"}, status_code=404)
    _log(request, "pitch.webm", 200)
    return FileResponse(VIDEO, media_type="video/webm", headers={"Cache-Control": "public, max-age=3600"})


@router.get("/t/mixrpc/video")
async def pitch_page(request: Request):
    _log(request, "video", 200)
    return _doc("mixrpc — 2-minute video pitch", f"""
<span class="tag">video pitch · 2 min · captions, no audio</span>
<h1>mixrpc in two minutes</h1>
<video controls preload="metadata" style="width:100%;border-radius:12px;border:1px solid #232b3b;background:#000" src="{BASE}/pitch.webm"></video>
<p class="dim">A screen recording of the live service on BNB Smart Chain mainnet. Nothing is mocked: the same demo runs for you below.</p>
<p><a class="btn" href="{BASE}/run">▶ Run the live demo yourself</a><a class="btn ghost" href="{BASE}/pitch.webm">Download (.webm)</a><a class="btn ghost" href="{REPO}">Source</a></p>
""")


def _host_role(h: str) -> str:
    if h.endswith("nymtech.net"):
        return "Nym network API: the client must fetch the mix-node list to build routes. Carries no app data."
    if h in ("ipwho.is", "api.ipify.org", "ifconfig.me", "icanhazip.com"):
        return "Real-IP baseline, read once before the tunnel is armed (the 'direct' side of the IP comparison)."
    if h == "example.com":
        return "Deliberate leak self-test (step 4)."
    return "Nym entry gateway: the mixnet's first hop. Sees Sphinx-encrypted packets, not destination or content."


@router.get("/t/mixrpc/run")
async def run_html(request: Request):
    if not _allow(request, "run", RUN_DAILY):
        _log(request, "run", 429)
        return _doc("mixrpc demo", '<h1>Demo limit reached</h1><p>This IP has used today\'s demo runs. Come back tomorrow (UTC).</p>')
    d = await run_demo()
    _log(request, "run", 200 if d["allOk"] else 503)
    g = d["guard"]
    lt = d["leaktest"] or {}
    rows = "".join(
        f'<tr><td>{_e(s["label"])}<br><code class="dim">{_e(s["method"])}</code></td>'
        f'<td>{"<b>" + _e(s["value"]) + "</b>" if s["ok"] else "<span class=bad>" + _e(s["value"]) + "</span>"}'
        f'{"<br><code class=dim>" + _e(s["raw"][:42] + ("…" if len(s["raw"]) > 42 else "")) + "</code>" if s.get("raw") else ""}</td>'
        f'<td class="n">{_e(s["ms"])} ms</td><td class="{"ok" if s["ok"] else "bad"}">{"✓" if s["ok"] else "✗"}</td></tr>'
        for s in d["steps"])
    def _mark(s):
        return ('<td class="ok">✓</td>' if s["ok"] else '<td class="dim">◌</td>' if s["ok"] is None else '<td class="bad">✗</td>')
    xrows = "".join(
        f'<tr><td>{_e(s["label"])}<br><code class="dim">{_e(s["method"])}</code></td>'
        f'<td>{"<b>" + _e(s["value"]) + "</b>" if s["ok"] else ("<span class=dim>" if s["ok"] is None else "<span class=bad>") + _e(s["value"]) + "</span>"}'
        f'{" <a href=" + chr(34) + _e(s["link"]) + chr(34) + ">view on BscScan testnet</a>" if s.get("link") else ""}</td>'
        f'<td class="n">{_e(s["ms"]) + " ms" if s.get("ms") else ""}</td>{_mark(s)}</tr>'
        for s in d.get("extras") or [])
    leak = set(g.get("clearnetAfterArm") or [])
    infra = set(g.get("nymInfraAfterArm") or [])
    selft = set(g.get("selfTestAfterArm") or [])

    def _after(h):
        if h in leak:
            return '<b class="bad">LEAK</b>'
        if h in infra:
            return "yes — Nym first hop (topology refresh / gateway reconnect)"
        if h in selft:
            return "yes — deliberate self-test"
        return "no"
    allh = list(g.get("clearnetHosts") or [])
    allh += [h for h in sorted(leak | infra | selft) if h not in allh]
    hosts = "".join(f'<tr><td><code>{_e(h)}</code></td><td>{_e(_host_role(h))}</td><td>{_after(h)}</td></tr>'
                    for h in allh) or '<tr><td colspan="3" class="dim">none reported</td></tr>'
    hb = d.get("heartbeat") or {}
    hbline = (f' Liveness: the service sends its own probe through the mixnet every {_e(hb.get("everySec"))} s '
              f'({_e(hb.get("sent"))} sent, {_e(hb.get("failed"))} failed this session); a dead tunnel is replaced automatically.') if hb else ""
    same = d["origin"]["ip"] and d["origin"]["ip"] == d["mixExit"]["ip"]
    down = "" if d["tunnelUp"] else ('<div class="card"><b class="bad">The mixnet tunnel is restarting right now.</b> '
                                     'mixrpc fails closed instead of falling back to a direct connection: no chain call left this server. '
                                     'A fresh tunnel takes about 15 seconds; this page reloads itself.</div>')
    body = f"""
<span class="tag">live result · BNB Smart Chain mainnet</span>
<h1>{"All calls went through the mixnet" if d["allOk"] else ("Tunnel restarting — failed closed, nothing leaked" if not d["tunnelUp"] else "Demo ran with errors")}</h1>
<p class="dim">Ran at {_e(d["ranAt"])} in {_e(d["tookMs"])} ms{" · reused result from a few seconds ago" if d["cached"] else ""}.
<a href="{BASE}/run">Run again</a></p>
{down}
<h2>① Who does BNB Chain see?</h2>
<div class="row">
<div class="card"><div class="k">This server's real IP (hidden)</div><div class="big">{_e(d["origin"]["ip"])}</div><div class="dim">{_e(d["origin"]["country"])}</div></div>
<div class="arrow">→</div>
<div class="card"><div class="k">What the BSC node saw (mixnet exit)</div><div class="big {"bad" if same else "ok"}">{_e(d["mixExit"]["ip"])}</div><div class="dim">{_e(d["mixExit"]["country"])} · tunnel up {_e(d["tunnelUptimeSec"])} s</div></div>
</div>
<p class="dim">The exit is assigned by the Nym network per tunnel session and changes whenever the tunnel restarts.</p>

<h2>② Real BNB Chain data, fetched through the mixnet</h2>
<div class="card"><table><tr><th>Query</th><th>Result</th><th>Latency</th><th></th></tr>{rows}</table></div>

{"<h2>②b The rest of the BNB stack, same tunnel: opBNB, Greenfield, and a signed testnet transaction</h2><div class=card><table><tr><th>Flow</th><th>Result</th><th>Latency</th><th></th></tr>" + xrows + "</table><p class=dim>Mainnet access is read-only by design; signed transactions are relayed on testnets only. The transaction is signed on this server with a throwaway demo wallet, so the node sees neither the sender's IP nor a wallet tied to anyone.</p></div>" if xrows else ""}

<h2>③ Bypass guard</h2>
<div class="row">
<div class="card"><div class="k">App connections to clearnet since tunnel armed</div><div class="big {"ok" if g.get("leaks") == 0 else "bad"}">{_e(g.get("leaks"))}</div></div>
<div class="card"><div class="k">Outbound connects inspected</div><div class="big">{_e(g.get("connects"))}</div></div>
<div class="card"><div class="k">Verdict</div><div class="big {"ok" if g.get("clean") else "bad"}">{"clean" if g.get("clean") else "—"}</div></div>
</div>

<div class="card"><table><tr><th>Every host this process ever opened a direct socket to</th><th>Why</th><th>After tunnel armed?</th></tr>{hosts}</table>
<p class="dim">BSC RPC nodes never appear here: chain traffic and its DNS only travel inside the mixnet.
Only the "LEAK" class (<code>clearnetAfterArm</code>) counts as a bypass, and it must stay empty.{hbline}
Full flow inventory: <a href="{REPO}/blob/main/report/ROUTING.md">ROUTING.md</a>.</p></div>

<h2>④ Leak test — does the guard actually catch a bypass?</h2>
<div class="card"><p>Attempted: <code>{_e(lt.get("attempted"))}</code></p>
<p>Guard detected it: <b class="{"ok" if lt.get("detected") else "bad"}">{_e(lt.get("detected"))}</b> · connects caught:
<code>{_e(", ".join(lt.get("detectedConnects") or []))}</code></p>
<p class="dim">The test connection is tagged, so it does not count as an app leak (app leaks still {_e(lt.get("appLeaks"))}).</p></div>

<p><a class="btn" href="{BASE}/run">▶ Run again</a><a class="btn ghost" href="{BASE}/#mcp">Use it from an AI agent</a></p>
"""
    return _doc("mixrpc live demo — BNB Chain through the Nym mixnet", body,
                refresh="" if d["tunnelUp"] else '<meta http-equiv="refresh" content="15">')


# ------------------------------------------------------------------ MCP (JSON responses, stateless)
_A = {"type": "string", "pattern": "^0x[0-9a-fA-F]{40}$"}
TOOLS = [
    {"name": "bnb_chain_status", "title": "BNB Chain status",
     "description": "Latest block number and gas price on BNB Smart Chain (default), opBNB, or their testnets, fetched through the Nym mixnet.",
     "inputSchema": {"type": "object", "properties": {"chain": {"type": "string", "enum": list(CHAINS), "description": "Default: bsc (mainnet). Also opbnb, bsc-testnet, opbnb-testnet"}}, "additionalProperties": False}},
    {"name": "bnb_get_balance", "title": "BNB balance of an address",
     "description": "Native BNB balance of any address, fetched through the Nym mixnet.",
     "inputSchema": {"type": "object", "properties": {"address": {**_A, "description": "Account address"}, "chain": {"type": "string", "enum": list(CHAINS), "description": "Default: bsc (mainnet). Also opbnb, bsc-testnet, opbnb-testnet"}}, "required": ["address"]}},
    {"name": "bnb_token_info", "title": "BEP-20 token info",
     "description": "Symbol, name, decimals and total supply of a BEP-20 token contract.",
     "inputSchema": {"type": "object", "properties": {"token": {**_A, "description": "BEP-20 contract address"}}, "required": ["token"]}},
    {"name": "bnb_token_balance", "title": "BEP-20 balance of a holder",
     "description": "Balance of a BEP-20 token held by an address.",
     "inputSchema": {"type": "object", "properties": {"token": {**_A, "description": "BEP-20 contract address"},
                                                      "holder": {**_A, "description": "Holder address"}}, "required": ["token", "holder"]}},
    {"name": "bnb_pair_price", "title": "PancakeSwap v2 pair reserves and price",
     "description": "Reserves and implied price of a PancakeSwap v2 (or compatible) pair contract.",
     "inputSchema": {"type": "object", "properties": {"pair": {**_A, "description": "Pair contract address. Default: CAKE/WBNB"}}}},
    {"name": "bnb_eth_call", "title": "Raw read-only contract call",
     "description": "Raw eth_call against any BNB Smart Chain contract (read-only), routed through the Nym mixnet.",
     "inputSchema": {"type": "object", "properties": {"to": {**_A, "description": "Contract address"},
                                                      "data": {"type": "string", "pattern": "^0x([0-9a-fA-F]{2}){4,2048}$", "description": "ABI-encoded call data"}, "chain": {"type": "string", "enum": list(CHAINS), "description": "Default: bsc (mainnet). Also opbnb, bsc-testnet, opbnb-testnet"}},
                     "required": ["to", "data"]}},
    {"name": "greenfield_status", "title": "BNB Greenfield chain head and storage providers",
     "description": "Chain id, latest height and the storage providers of BNB Greenfield mainnet, fetched through the Nym mixnet.",
     "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}},
    {"name": "greenfield_bucket", "title": "BNB Greenfield bucket metadata",
     "description": "Owner, visibility, id and status of a BNB Greenfield bucket, read through the Nym mixnet.",
     "inputSchema": {"type": "object", "properties": {"bucket": {"type": "string", "pattern": "^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", "description": "Bucket name, e.g. bnb"}},
                     "required": ["bucket"]}},
    {"name": "bnb_testnet_send_raw_transaction", "title": "Broadcast a signed transaction on a BNB testnet",
     "description": "Relays an already-signed raw transaction to BSC testnet or opBNB testnet through the Nym mixnet, so the node never sees the sender's IP. "
                    "Testnets only; mainnet writes are refused. The caller signs; no key is sent to this server.",
     "inputSchema": {"type": "object", "properties": {"rawTransaction": {"type": "string", "pattern": "^0x([0-9a-fA-F]{2}){60,4096}$", "description": "Signed, RLP-encoded transaction"},
                                                      "chain": {"type": "string", "enum": list(TESTNETS), "description": "Default: bsc-testnet"}},
                     "required": ["rawTransaction"]}},
    {"name": "privacy_route_status", "title": "Mixnet route and leak guard status",
     "description": "Real origin IP vs. the Nym mixnet exit IP the chain sees, tunnel uptime, and the bypass guard's leak count.",
     "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}},
]
for _t in TOOLS:
    _ro = _t["name"] != "bnb_testnet_send_raw_transaction"
    _t["annotations"] = {"readOnlyHint": _ro, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True}


def _need(args: dict, key: str) -> str:
    v = args.get(key)
    if not isinstance(v, str) or not _ADDR.match(v):
        raise MixError(f"'{key}' must be a 0x-prefixed 40-hex-digit address")
    return v


async def _token(token: str) -> dict:
    sym, name, dec, sup = await asyncio.gather(
        rpc("eth_call", _call(token, "0x95d89b41")), rpc("eth_call", _call(token, "0x06fdde03")),
        rpc("eth_call", _call(token, "0x313ce567")), rpc("eth_call", _call(token, "0x18160ddd")))
    d = int(dec[0], 16) if dec[0] and dec[0] != "0x" else 18
    return {"token": token, "symbol": _abi_string(sym[0]), "name": _abi_string(name[0]), "decimals": d,
            "totalSupply": _units(sup[0], d), "totalSupplyRaw": str(int(sup[0], 16))}


async def _tool(name: str, a: dict) -> dict:
    if name == "privacy_route_status":
        st = await _get("/status", timeout=10)
        if not st:
            raise MixError("mixnet tunnel is restarting; retry in ~15 s")
        return {"originIp": st.get("directIp"), "originCountry": st.get("directCountry"), "mixExitIp": st.get("mixExitIp"),
                "mixExitCountry": st.get("mixExitCountry"), "tunnelUptimeSec": st.get("tunnelUptimeSec"), "guard": st.get("guard")}
    ch = a.get("chain") or "bsc"
    if not isinstance(ch, str) or ch not in CHAINS:
        raise MixError("'chain' must be one of: " + ", ".join(CHAINS))
    if name == "greenfield_status":
        (head, ms), (sps, _) = await asyncio.gather(gf("latest"), gf("sps"))
        return {"network": "greenfield-mainnet", **head, "storageProviders": sps.get("sps"), "latencyMs": ms}
    if name == "greenfield_bucket":
        b = a.get("bucket")
        if not isinstance(b, str) or not re.match(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", b):
            raise MixError("'bucket' must be a Greenfield bucket name (3-63 chars: a-z, 0-9, dot, hyphen)")
        data, ms = await gf("bucket/" + b)
        return {"network": "greenfield-mainnet", **data, "latencyMs": ms}
    if name == "bnb_testnet_send_raw_transaction":
        raw = a.get("rawTransaction")
        if not isinstance(raw, str) or not re.match(r"^0x([0-9a-fA-F]{2}){60,4096}$", raw):
            raise MixError("'rawTransaction' must be a 0x-prefixed signed transaction")
        tch = a.get("chain") or "bsc-testnet"
        r, ms = await rpc("eth_sendRawTransaction", [raw], tch)
        return {"chain": tch, "chainId": CHAINS[tch][0], "txHash": r, "latencyMs": ms}
    if name == "bnb_chain_status":
        b, g = await asyncio.gather(rpc("eth_blockNumber", [], ch), rpc("eth_gasPrice", [], ch))
        return {"chain": ch, "chainId": CHAINS[ch][0], "blockNumber": int(b[0], 16), "gasPriceGwei": int(g[0], 16) / 1e9, "latencyMs": max(b[1], g[1])}
    if name == "bnb_get_balance":
        addr = _need(a, "address")
        r, ms = await rpc("eth_getBalance", [addr, "latest"], ch)
        return {"chain": ch, "address": addr, "balanceBNB": _units(r), "balanceWei": str(int(r, 16)), "latencyMs": ms}
    if name == "bnb_token_info":
        return await _token(_need(a, "token"))
    if name == "bnb_token_balance":
        token, holder = _need(a, "token"), _need(a, "holder")
        bal, dec, sym = await asyncio.gather(rpc("eth_call", _call(token, "0x70a08231" + _pad(holder))),
                                             rpc("eth_call", _call(token, "0x313ce567")), rpc("eth_call", _call(token, "0x95d89b41")))
        d = int(dec[0], 16) if dec[0] and dec[0] != "0x" else 18
        return {"token": token, "symbol": _abi_string(sym[0]), "holder": holder, "balance": _units(bal[0], d), "balanceRaw": str(int(bal[0], 16))}
    if name == "bnb_pair_price":
        pair = a.get("pair") or PAIR
        if not _ADDR.match(str(pair)):
            raise MixError("'pair' must be a 0x address")
        rs, t0, t1 = await asyncio.gather(rpc("eth_call", _call(pair, "0x0902f1ac")), rpc("eth_call", _call(pair, "0x0dfe1681")),
                                          rpc("eth_call", _call(pair, "0xd21220a7")))
        a0, a1 = "0x" + t0[0][-40:], "0x" + t1[0][-40:]
        m = await asyncio.gather(rpc("eth_call", _call(a0, "0x95d89b41")), rpc("eth_call", _call(a0, "0x313ce567")),
                                 rpc("eth_call", _call(a1, "0x95d89b41")), rpc("eth_call", _call(a1, "0x313ce567")))
        r0, r1 = _units("0x" + rs[0][2:66], int(m[1][0], 16)), _units("0x" + rs[0][66:130], int(m[3][0], 16))
        s0, s1 = _abi_string(m[0][0]), _abi_string(m[2][0])
        return {"pair": pair, "token0": {"address": a0, "symbol": s0, "reserve": r0}, "token1": {"address": a1, "symbol": s1, "reserve": r1},
                "price": {f"{s0}_in_{s1}": r1 / r0 if r0 else None, f"{s1}_in_{s0}": r0 / r1 if r1 else None}}
    if name == "bnb_eth_call":
        to, data = _need(a, "to"), a.get("data")
        if not isinstance(data, str) or not re.match(r"^0x([0-9a-fA-F]{2}){4,2048}$", data):
            raise MixError("'data' must be 0x-prefixed ABI-encoded call data")
        r, ms = await rpc("eth_call", _call(to, data), ch)
        return {"chain": ch, "to": to, "result": r, "latencyMs": ms}
    raise MixError(f"unknown tool '{name}'")


INSTRUCTIONS = ("Private access to the BNB stack: reads on BNB Smart Chain, opBNB and BNB Greenfield, and relay of signed transactions on testnets. Every request is routed through the Nym mixnet, so the RPC provider sees a "
                "mixnet exit IP instead of the caller. Calls take roughly 1-7 seconds because of mixnet latency. "
                "Each result includes a 'route' object with the exit IP and the leak guard state.")


async def _mcp_one(msg: dict):
    mid, method = msg.get("id"), msg.get("method")
    if method == "initialize":
        ver = (msg.get("params") or {}).get("protocolVersion") or "2025-06-18"
        return {"jsonrpc": "2.0", "id": mid, "result": {
            "protocolVersion": ver if ver in ("2024-11-05", "2025-03-26", "2025-06-18") else "2025-06-18",
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "bnb-private-rpc", "title": "mixrpc — BNB Chain over the Nym mixnet", "version": "0.2.0"},
            "instructions": INSTRUCTIONS}}
    if mid is None:
        return None   # notification
    if method == "ping":
        return {"jsonrpc": "2.0", "id": mid, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": mid, "result": {"tools": TOOLS}}
    if method == "tools/call":
        p = msg.get("params") or {}
        try:
            data = await _tool(str(p.get("name")), p.get("arguments") or {})
            if p.get("name") != "privacy_route_status":
                st = await _get("/status", timeout=10)
                data["route"] = {"via": "Nym mixnet", "exitIp": st.get("mixExitIp"), "exitCountry": st.get("mixExitCountry"),
                                 "guardLeaks": (st.get("guard") or {}).get("leaks"), "guardClean": (st.get("guard") or {}).get("clean")}
            return {"jsonrpc": "2.0", "id": mid, "result": {"content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}],
                                                             "structuredContent": data, "isError": False}}
        except (MixError, ValueError, TypeError, IndexError) as e:
            text = str(e) if isinstance(e, MixError) else "the contract returned data this tool could not decode (is the address the right kind of contract?)"
            return {"jsonrpc": "2.0", "id": mid, "result": {"content": [{"type": "text", "text": text}], "isError": True}}
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"Method not found: {method}"}}


_MCP_CORS = {"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "*", "Access-Control-Allow-Methods": "POST, GET, OPTIONS",
             "Access-Control-Expose-Headers": "Mcp-Session-Id"}


@router.options("/t/mixrpc/mcp")
async def mcp_options():
    return Response(status_code=204, headers=_MCP_CORS)


@router.get("/t/mixrpc/mcp")
async def mcp_get(request: Request):
    if "text/html" in (request.headers.get("accept") or ""):
        return Response(status_code=303, headers={"Location": f"{BASE}/#mcp"})
    return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32000, "message": "This server answers POST only (no SSE stream)."}},
                        status_code=405, headers={**_MCP_CORS, "Allow": "POST, OPTIONS"})


@router.post("/t/mixrpc/mcp")
async def mcp_post(request: Request):
    if not _allow(request, "mcp", MCP_DAILY):
        return _limited(request, "mcp")
    try:
        raw = await request.body()
        if len(raw) > 20000:
            raise ValueError
        msg = json.loads(raw)
    except ValueError:
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400, headers=_MCP_CORS)
    if isinstance(msg, list):
        if len(msg) > 5:
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Batch too large"}}, status_code=400, headers=_MCP_CORS)
        outs = [o for o in [await _mcp_one(m) for m in msg if isinstance(m, dict)] if o]
        what = "mcp:batch"
        res = outs
    elif isinstance(msg, dict):
        res = await _mcp_one(msg)
        what = "mcp:" + str(msg.get("method")) + (":" + str((msg.get("params") or {}).get("name")) if msg.get("method") == "tools/call" else "")
    else:
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}}, status_code=400, headers=_MCP_CORS)
    _log(request, what[:80], 200)
    if not res:
        return Response(status_code=202, headers=_MCP_CORS)
    return JSONResponse(res, headers=_MCP_CORS)
