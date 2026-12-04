// FLOP Testnet agent: pay independent miners for inference sessions.
// MAX_FLOP=all : every session escrows the whole free balance minus a 0.5 FLOP reserve (fees + refund calls).
// Up to MAX_SESSIONS (default 3) settled sessions per run, one miner each.
// Miners come first from THIS wallet's own most recent successful sessions (miner-history.json).
// Public comments + explorer are only used when those miners are missing or fail.
import { readFileSync, writeFileSync } from "node:fs";
import { randomBytes } from "node:crypto";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate } from "@polkadot/util-crypto";
import { ApiPromise, WsProvider } from "@polkadot/api";
import * as sdk from "@flop-labs/sdk";

const GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const RPC_HTTP = "https://testnet.flop.network/";
const RPC_WS = "wss://testnet.flop.network";
const EXPLORER = "https://testnet.flopscan.io/api/miners/";
const SEND = process.env.SEND === "true";
const ALL = (process.env.MAX_FLOP || "").trim().toLowerCase() === "all";
const SS58 = /\b5[1-9A-HJ-NP-Za-km-z]{46,47}\b/g;
const SS58_EXACT = /^5[1-9A-HJ-NP-Za-km-z]{46,47}$/;
const SKIP_HOSTS = /(^|\.)(github\.com|githubusercontent\.com|flop\.network|flop\.finance|flopscan\.io|polkadot\.js\.org|x\.com|twitter\.com|discord\.com|t\.me)$/;
const T_START = Date.now();
const SESSION_TIMEOUT_MS = 22 * 60 * 1000; // a bit above maxDurationSeconds (20 min)
const NEW_SESSION_DEADLINE_MS = 35 * 60 * 1000; // do not start another session after this
const HISTORY_FILE = process.env.HISTORY_FILE || "miner-history.json";
const HISTORY_KEEP = 20; // entries kept in the history file
const HISTORY_LOOK = 8; // most recent distinct miners checked for being alive

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const stop = (m) => { console.error("STOP: " + m); process.exit(1); };
const short = (e, n = 300) => String(e && e.message ? e.message : e).slice(0, n);
const hex = (u8) => Buffer.from(u8).toString("hex");
const fmt = (w) => (Number(w / 10_000_000_000_000n) / 100000).toFixed(5);

function parseFlop(s) {
  if (!/^\d+(\.\d{1,18})?$/.test(s)) stop("an amount setting is not a valid number");
  const [a, b = ""] = s.split(".");
  return BigInt(a + b.padEnd(18, "0"));
}

// FLOP that always stays free for fees and refund calls (default 0.5)
const RESERVE = parseFlop((process.env.RESERVE_FLOP || "").trim() || "0.5");

async function connect() {
  const provider = new WsProvider(RPC_WS, 2500, {}, 20000);
  let timer;
  try {
    return await Promise.race([
      ApiPromise.create({ provider }),
      new Promise((_, rej) => { timer = setTimeout(() => rej(new Error("websocket connect timeout")), 60000); }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function assertTestnet(api) {
  if (api.genesisHash.toHex() !== GENESIS) stop("connected chain is not Testnet");
  const dec = api.registry.chainDecimals?.[0];
  if (dec !== 18) console.log(`WARNING: chain reports ${dec} decimals, this script assumes 18`);
}

async function freeOf(api, address) {
  return (await api.query.system.account(address)).data.free.toBigInt();
}

// free / reserved / frozen of the wallet (frozen can be missing on some runtimes)
async function balanceInfo(api, address) {
  const d = (await api.query.system.account(address)).data;
  const big = (x) => (x && typeof x.toBigInt === "function" ? x.toBigInt() : 0n);
  return { free: big(d.free), reserved: big(d.reserved), frozen: big(d.frozen ?? d.miscFrozen) };
}

async function http(url, body, ms = 8000, maxLen = 16384) {
  const ctl = new AbortController();
  const t = setTimeout(() => ctl.abort(), ms);
  try {
    const res = await fetch(url, {
      method: body ? "POST" : "GET",
      headers: body
        ? { "content-type": "application/json", "user-agent": "flop-testnet-agent/1.0" }
        : { "user-agent": "flop-testnet-agent/1.0" },
      body: body ? JSON.stringify(body) : undefined,
      redirect: "error",
      signal: ctl.signal,
    });
    const text = await res.text();
    if (text.length > maxLen) return { status: res.status, json: null };
    let json = null;
    try { json = JSON.parse(text); } catch {}
    return { status: res.status, json };
  } catch {
    return { status: 0, json: null };
  } finally {
    clearTimeout(t);
  }
}

// Only public HTTPS hostnames (no IPs, no localhost, no redirects).
function safeOrigin(u) {
  let x;
  try { x = new URL(u); } catch { return null; }
  if (x.protocol !== "https:" || x.username || x.password) return null;
  const h = x.hostname.toLowerCase();
  if (!h.includes(".") || h.includes(":") || /^\d+\.\d+\.\d+\.\d+$/.test(h)) return null;
  if (/(^|\.)(localhost|local|internal|lan|home|corp)$/.test(h)) return null;
  return x.origin;
}

// ---------- own history: miners this wallet already settled with ----------
function loadHistory() {
  try {
    const arr = JSON.parse(readFileSync(HISTORY_FILE, "utf8"));
    if (!Array.isArray(arr)) return [];
    return arr
      .map((h) => ({
        miner: String(h?.miner || ""),
        endpoint: safeOrigin(String(h?.endpoint || "")),
        lastOk: Number(h?.lastOk) || 0,
        count: Number(h?.count) || 1,
      }))
      .filter((h) => SS58_EXACT.test(h.miner) && h.endpoint)
      .sort((a, b) => b.lastOk - a.lastOk);
  } catch {
    return [];
  }
}

function recordSuccess(c) {
  const old = loadHistory();
  const prev = old.find((h) => h.miner === c.miner && h.endpoint === c.endpoint);
  const rest = old.filter((h) => h !== prev);
  rest.unshift({ miner: c.miner, endpoint: c.endpoint, lastOk: Date.now(), count: (prev?.count || 0) + 1 });
  try {
    writeFileSync(HISTORY_FILE, JSON.stringify(rest.slice(0, HISTORY_KEEP), null, 2));
  } catch (e) {
    console.log("could not save history:", short(e, 100));
  }
}

// ---------- discovery outside (public comments + explorer) ----------
function discover() {
  const raw = readFileSync("comments.txt", "utf8");
  const pairs = new Map();
  for (const chunk of raw.split("=====COMMENT=====")) {
    const addrs = [...new Set(chunk.match(SS58) || [])];
    const urls = [...new Set((chunk.match(/https:\/\/[^\s)>\]"'`<]+/g) || []).map(safeOrigin).filter(Boolean))]
      .filter((o) => !SKIP_HOSTS.test(new URL(o).hostname));
    if (!addrs.length || !urls.length) continue;
    const add = (a, u) => pairs.set(a + "|" + u, { miner: a, endpoint: u });
    if (addrs.length === urls.length) addrs.forEach((a, i) => add(a, urls[i]));
    else if (addrs.length === 1) urls.forEach((u) => add(addrs[0], u));
    else if (urls.length === 1) addrs.forEach((a) => add(a, urls[0]));
  }
  return [...pairs.values()].slice(0, 400);
}

async function pool(items, n, fn) {
  const out = [];
  let i = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (i < items.length) { const k = i++; out[k] = await fn(items[k]); }
  }));
  return out;
}

async function rank(c) {
  const r = await http(EXPLORER + c.miner, null, 8000, 600000);
  const j = r.json;
  if (r.status !== 200 || !j) return null;
  if (j.isActive === false || j.blacklisted === true) return null;
  const cutoff = Date.now() - 6 * 3600 * 1000;
  const paid = (j?.work?.recentSessions || []).filter((s) => {
    if (s.paymentStatus !== "PAID") return false;
    const t = Date.parse(s.updatedAt || s.openedAt || "");
    return Number.isNaN(t) || t >= cutoff;
  });
  if (!paid.length) return null;
  let minEscrow = 0n;
  const es = paid.map((s) => { try { return BigInt(String(s.escrow).split(".")[0]); } catch { return null; } })
    .filter((x) => x !== null);
  if (es.length) minEscrow = es.reduce((a, b) => (a < b ? a : b));
  return { ...c, paid: paid.length, minEscrow };
}

async function proof(c) {
  const challenge = randomBytes(32).toString("hex");
  const r = await http(c.endpoint + "/session/info-proof", { challenge }, 10000, 16384);
  const p = r.json?.proof || r.json;
  const slug = p?.model_identity?.requested_slug;
  if (r.status !== 200 || typeof slug !== "string" || !slug) return null;
  return { ...c, slug };
}

// a history miner is usable if the explorer does not flag it and it still answers info-proof
async function checkHistory(h) {
  const r = await http(EXPLORER + h.miner, null, 8000, 600000);
  if (r.json && (r.json.isActive === false || r.json.blacklisted === true)) return null;
  const p = await proof({ miner: h.miner, endpoint: h.endpoint, paid: h.count, minEscrow: 0n });
  return p ? { ...p, from: "history" } : null;
}

async function loadHistoryList() {
  const seenMiners = new Set();
  const top = [];
  for (const h of loadHistory()) {
    if (seenMiners.has(h.miner)) continue;
    seenMiners.add(h.miner);
    top.push(h);
    if (top.length >= HISTORY_LOOK) break;
  }
  return (await pool(top, 4, checkHistory)).filter(Boolean); // keeps recency order
}

async function main() {
  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  console.log("Wallet address:", pair.address);

  const minSpend = parseFlop(process.env.MIN_FLOP || "0.5");
  const capEnv = (process.env.MAX_SESSION_FLOP || "").trim(); // optional safety cap per session, empty = no cap
  const cap = capEnv ? parseFlop(capEnv) : 0n;
  const maxSessions = Math.max(1, Number(process.env.MAX_SESSIONS || "3") || 1);
  const maxAttempts = Math.max(maxSessions, Number(process.env.MAX_ATTEMPTS || "5") || maxSessions);
  const spendableOf = (free) => {
    let s = free > RESERVE ? free - RESERVE : 0n;
    if (cap > 0n && s > cap) s = cap;
    return s;
  };

  let g;
  for (let k = 0; k < 4; k++) {
    g = await http(RPC_HTTP, { jsonrpc: "2.0", id: 1, method: "chain_getBlockHash", params: [0] }, 15000);
    if (g.json?.result) break;
    console.log("RPC genesis check got no answer, retrying...");
    await sleep(5000);
  }
  if (!g.json?.result) stop("RPC did not answer the genesis check; try again later (nothing was paid)");
  if (g.json.result !== GENESIS) stop("RPC block 0 does not match the Testnet genesis");

  let api = null;
  let escrow;
  if (ALL) {
    api = await connect();
    assertTestnet(api);
    const free0 = await freeOf(api, pair.address);
    escrow = spendableOf(free0);
    const b0 = await balanceInfo(api, pair.address);
    console.log(`free FLOP: ${fmt(free0)} (reserved ${fmt(b0.reserved)}, frozen ${fmt(b0.frozen)})`);
    if (escrow < minSpend) stop(`not enough free FLOP to spend (need at least ${fmt(minSpend)} above the ${fmt(RESERVE)} FLOP reserve)`);
    console.log(`all-in mode: each session escrows everything above the ${fmt(RESERVE)} FLOP reserve (now ${fmt(escrow)} FLOP), up to ${maxSessions} sessions`);
  } else {
    escrow = parseFlop(process.env.MAX_FLOP || "0.005");
  }

  // ----- build the miner queue: own history first, outside only when needed -----
  let queue = [];
  let outsideLoaded = false;
  const seen = new Set(); // miners already queued or tried

  const loadOutside = async () => {
    outsideLoaded = true;
    const esc = ALL ? spendableOf(await freeOf(api, pair.address)) : escrow;
    let found;
    try {
      found = discover();
    } catch (e) {
      console.log("public comments not available:", short(e, 120));
      return [];
    }
    console.log("candidate pairs found in public issues:", found.length);
    const ranked = (await pool(found, 6, rank)).filter(Boolean)
      .filter((c) => !seen.has(c.miner) && c.minEscrow <= esc)
      .sort((a, b) => b.paid - a.paid)
      .slice(0, 20);
    console.log("recently settled on the explorer:", ranked.length);
    const ok = (await pool(ranked, 4, proof)).filter(Boolean).map((c) => ({ ...c, from: "outside" }));
    ok.forEach((c) => seen.add(c.miner));
    return ok;
  };

  const om = (process.env.MINER || "").trim();
  const oe = safeOrigin((process.env.ENDPOINT || "").trim());
  if (om && oe) {
    if (!SS58_EXACT.test(om)) stop("MINER is not an SS58 address");
    const p = await proof({ miner: om, endpoint: oe, paid: 0, minEscrow: 0n });
    queue = p ? [{ ...p, from: "pinned" }] : [];
    outsideLoaded = true; // pinned mode never goes outside
  } else {
    queue = await loadHistoryList();
    queue.forEach((c) => seen.add(c.miner));
    console.log(`my recent miners with a working info-proof: ${queue.length} (want ${maxSessions})`);
    if (queue.length < maxSessions) queue.push(...await loadOutside());
  }
  console.log("miners ready:", queue.length);
  for (const c of queue.slice(0, 8)) {
    console.log(`candidate ${c.miner.slice(0, 8)}... ${new URL(c.endpoint).hostname} model=${c.slug} [${c.from}]`);
  }
  if (!queue.length) stop("no verified miner found right now; try again later");

  if (!SEND) {
    console.log("DRY RUN: nothing was paid.");
    if (api) await api.disconnect();
    process.exit(0);
  }

  if (!api) {
    api = await connect();
    assertTestnet(api);
  }
  const spec = api.runtimeVersion.specVersion.toNumber();
  const supported = sdk.SUPPORTED_SPEC_VERSIONS;
  if (supported && ![...supported].map(Number).includes(spec)) stop(`SDK does not support runtime ${spec}`);

  let done = 0;
  let attempts = 0;
  while (done < maxSessions && attempts < maxAttempts) {
    // after a settled session only continue in all-in mode and inside the time budget
    if (done > 0 && (!ALL || Date.now() - T_START > NEW_SESSION_DEADLINE_MS)) break;
    if (!queue.length) {
      if (outsideLoaded) break;
      console.log("my recent miners are used up, looking outside...");
      queue = await loadOutside();
      if (!queue.length) break;
    }
    const c = queue.shift();
    attempts++;

    // re-read the balance for every miner, because a failed try may still hold funds for a while
    const free = await freeOf(api, pair.address);
    let esc = escrow;
    if (ALL) {
      esc = spendableOf(free);
      if (esc < minSpend) {
        if (done > 0) break;
        stop("not enough free FLOP left to try another miner; will retry later");
      }
    } else if (free < esc + RESERVE) {
      stop("not enough free FLOP for the escrow and fees");
    }

    console.log(`session ${done + 1}/${maxSessions}: paying ${c.miner.slice(0, 8)}... at ${new URL(c.endpoint).hostname} (model ${c.slug}, ${c.from}) escrow ${fmt(esc)} FLOP`);
    let preparedId = null;
    let tid;
    try {
      const chat = {
        version: "flop.chat-turn.v2",
        model: c.slug,
        messages: [
          { role: "system", content: "/no_think\nAnswer in one short sentence." },
          { role: "user", content: "Say hello in one short sentence. /no_think" },
        ],
        max_tokens: 64,
      };
      const result = await Promise.race([
        sdk.runDirectSession({
          api,
          signer: pair,
          miner: c.miner,
          endpoint: c.endpoint,
          model: c.slug,
          chat,
          maxFlop: esc,
          via: "force",
          maxDurationSeconds: 1200,
          onPrepared: async (intent) => { preparedId = hex(intent.channelId); console.log("channel prepared:", preparedId); },
          onVerified: async () => { console.log("reply verified"); },
        }),
        new Promise((_, rej) => { tid = setTimeout(() => rej(new Error("session timeout")), SESSION_TIMEOUT_MS); }),
      ]);
      done++;
      recordSuccess(c);
      await sleep(4000);
      const after = await freeOf(api, pair.address);
      const used = free - after;
      console.log("SPEND OK");
      console.log("miner:", c.miner);
      console.log("escrow locked:", fmt(esc), "FLOP");
      console.log("balance used (approx, incl. fees):", used >= 0n ? fmt(used) : "-" + fmt(-used), "FLOP");
      console.log("channel:", hex(result.channelId));
      console.log("settleTx:", String(result.settleTx || ""));
      console.log("reply:", String(result.reply || "").slice(0, 120).replace(/\s+/g, " "));
    } catch (e) {
      const msg = short(e);
      console.log("session failed:", msg);
      try {
        const b = await balanceInfo(api, pair.address);
        console.log(`balance after failure: free ${fmt(b.free)}, reserved ${fmt(b.reserved)}, frozen ${fmt(b.frozen)} FLOP`);
      } catch {}
      if (msg === "session timeout") stop(`open outcome unknown; session timed out${preparedId ? " (channel " + preparedId + ")" : " before a channel was prepared"}; not retrying. Check the explorer before running again.`);
      if (/outcome unknown/i.test(msg)) stop("open outcome unknown; not retrying. Keep the channel id printed above.");
      if (/recovery failed/i.test(msg)) stop(`open outcome unknown; on-chain recovery failed${preparedId ? " (channel " + preparedId + ")" : ""}; escrow may still be locked. Run the recover workflow with this channel id before spending again.`);
      await sleep(5000);
    } finally {
      clearTimeout(tid);
    }
  }

  await api.disconnect();
  if (done > 0) {
    console.log(`sessions settled: ${done}/${maxSessions}`);
    process.exit(0);
  }
  stop("no miner completed a paid session");
}

main().catch((e) => stop(short(e)));
