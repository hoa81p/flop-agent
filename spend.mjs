// FLOP Testnet agent: pay one independent miner for an inference session.
// MAX_FLOP=all spends the whole free balance minus a fee reserve in one session.
import { readFileSync } from "node:fs";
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
const SKIP_HOSTS = /(^|\.)(github\.com|githubusercontent\.com|flop\.network|flop\.finance|flopscan\.io|polkadot\.js\.org|x\.com|twitter\.com|discord\.com|t\.me)$/;
const RESERVE = 500_000_000_000_000_000n; // keep 0.5 FLOP free for fees and refund calls
const SESSION_TIMEOUT_MS = 28 * 60 * 1000; // give up on one paid session after 28 minutes
const MAX_GAS = process.env.MAX_GAS_FLOP ? null : 200_000_000_000_000_000n; // skip the session when the fee to open a channel is above 0.2 FLOP

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const shuffle = (arr) => { const x = [...arr]; for (let i = x.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [x[i], x[j]] = [x[j], x[i]]; } return x; };
const stop = (m) => { console.error("STOP: " + m); process.exit(1); };
const hex = (u8) => Buffer.from(u8).toString("hex");
const fmt = (w) => (Number(w / 10_000_000_000_000n) / 100000).toFixed(5);

function parseFlop(s) {
  if (!/^\d+(\.\d{1,18})?$/.test(s)) stop("an amount setting is not a valid number");
  const [a, b = ""] = s.split(".");
  return BigInt(a + b.padEnd(18, "0"));
}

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

async function freeOf(api, address) {
  return (await api.query.system.account(address)).data.free.toBigInt();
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
  const cutoff = Date.now() - 48 * 3600 * 1000; // settled within the last 48 hours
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

// Ask the chain what opening a channel (computeChannel.forceOpen) would cost right now. Nothing is sent.
async function estimateOpenFee(api, pair) {
  const fn = api.tx.computeChannel && api.tx.computeChannel.forceOpen;
  if (!fn) return null;
  const args = fn.meta.args.map((a) => api.registry.createType(api.registry.createLookupType(a.type)));
  const info = await fn(...args).paymentInfo(pair);
  return info.partialFee.toBigInt();
}

// Skip the whole session (and rest until the next run) when the gas is too high.
async function gasGate(api, pair) {
  const limit = process.env.MAX_GAS_FLOP ? parseFlop(process.env.MAX_GAS_FLOP.trim()) : MAX_GAS;
  let fee = null;
  try { fee = await estimateOpenFee(api, pair); } catch (e) {
    console.log("fee estimate failed:", String((e && e.message) || e).slice(0, 160));
  }
  if (fee === null) {
    console.log("SKIP: gas unknown, cannot estimate the fee to open a channel; resting until the next run (nothing was paid)");
    await api.disconnect();
    process.exit(0);
  }
  console.log(`gas to open a channel: ${fmt(fee)} FLOP (limit ${fmt(limit)} FLOP)`);
  if (fee > limit) {
    console.log(`SKIP: gas too high (${fmt(fee)} > ${fmt(limit)} FLOP); skipping this session and resting until the next run (nothing was paid)`);
    await api.disconnect();
    process.exit(0);
  }
}

async function main() {
  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  console.log("Wallet address:", pair.address);

  const minSpend = parseFlop(process.env.MIN_FLOP || "0.5");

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
    if (api.genesisHash.toHex() !== GENESIS) stop("connected chain is not Testnet");
    const free0 = await freeOf(api, pair.address);
    const spendable = free0 > RESERVE ? free0 - RESERVE : 0n;
    console.log(`free FLOP: ${fmt(free0)}`);
    if (spendable < minSpend) stop(`not enough free FLOP to spend (need at least ${fmt(minSpend)} above the fee reserve)`);
    escrow = spendable;
    console.log(`all-in mode: escrow would be ${fmt(escrow)} FLOP`);
  } else {
    escrow = parseFlop(process.env.MAX_FLOP || "0.005");
  }

  if (!api) {
    api = await connect();
    if (api.genesisHash.toHex() !== GENESIS) stop("connected chain is not Testnet");
  }
  await gasGate(api, pair);

  let list;
  let outside = false;
  const om = (process.env.MINER || "").trim();
  const oe = safeOrigin((process.env.ENDPOINT || "").trim());
  if (om && oe) {
    if (!/^5[1-9A-HJ-NP-Za-km-z]{46,47}$/.test(om)) stop("MINER is not an SS58 address");
    const p = await proof({ miner: om, endpoint: oe, paid: 0, minEscrow: 0n });
    list = p ? [p] : [];
  } else {
    const found = discover();
    console.log("candidate pairs found in public issues:", found.length);
    // 1) miners that recently settled payments on the explorer
    const rankedAll = (await pool(found, 6, rank)).filter(Boolean);
    const ranked = rankedAll
      .filter((c) => c.minEscrow <= escrow)
      .sort((a, b) => b.paid - a.paid)
      .slice(0, 30);
    console.log("recently settled on the explorer:", ranked.length);
    list = (await pool(ranked, 4, proof)).filter(Boolean);
    // 2) only when none of them is ready: look at the other candidates from the public issues
    if (!list.length) {
      outside = true;
      console.log("no miner with a recent settled payment is ready; looking at other candidates");
      const seen = new Set(rankedAll.map((c) => c.miner + "|" + c.endpoint));
      const others = shuffle(found.filter((c) => !seen.has(c.miner + "|" + c.endpoint))).slice(0, 40);
      const po = (await pool(others, 4, proof)).filter(Boolean);
      list = po.map((c) => ({ ...c, paid: 0, minEscrow: 0n }));
    }
  }
  console.log(outside ? "source: other candidates (no recent settled payment)" : "source: miners with recent settled payments");
  console.log("miners with a working info-proof:", list.length);
  for (const c of list.slice(0, 8)) {
    console.log(`candidate ${c.miner.slice(0, 8)}... ${new URL(c.endpoint).hostname} model=${c.slug} paid48h=${c.paid}`);
  }
  if (!list.length) stop("no verified miner found right now; try again later");

  if (!SEND) {
    console.log("DRY RUN: nothing was paid.");
    if (api) await api.disconnect();
    process.exit(0);
  }

  if (!api) {
    api = await connect();
    if (api.genesisHash.toHex() !== GENESIS) stop("connected chain is not Testnet");
  }
  const spec = api.runtimeVersion.specVersion.toNumber();
  const supported = sdk.SUPPORTED_SPEC_VERSIONS;
  if (supported && ![...supported].map(Number).includes(spec)) stop(`SDK does not support runtime ${spec}`);

  for (const c of list.slice(0, 3)) {
    // re-read the balance for every miner, because a failed try may still hold funds for a while
    const free = await freeOf(api, pair.address);
    let esc = escrow;
    if (ALL) {
      esc = free > RESERVE ? free - RESERVE : 0n;
      if (esc < minSpend) stop("not enough free FLOP left to try another miner; will retry later");
    } else if (free < esc + RESERVE) {
      stop("not enough free FLOP for the escrow and fees");
    }
    console.log(`paying ${c.miner.slice(0, 8)}... at ${new URL(c.endpoint).hostname} (model ${c.slug}) escrow ${fmt(esc)} FLOP`);
    let preparedId = null;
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
      const timer = { id: null };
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
        new Promise((_, rej) => { timer.id = setTimeout(() => rej(new Error("session timeout")), SESSION_TIMEOUT_MS); }),
      ]);
      clearTimeout(timer.id);
      console.log("SPEND OK");
      console.log("miner:", c.miner);
      console.log("spent FLOP:", fmt(esc));
      console.log("channel:", hex(result.channelId));
      console.log("settleTx:", String(result.settleTx || ""));
      console.log("reply:", String(result.reply || "").slice(0, 120).replace(/\s+/g, " "));
      await api.disconnect();
      process.exit(0);
    } catch (e) {
      const msg = String(e?.message || e).slice(0, 300);
      console.log("session failed:", msg);
      if (msg === "session timeout") stop(`open outcome unknown; session timed out${preparedId ? " (channel " + preparedId + ")" : " before a channel was prepared"}; not retrying. Check the explorer before running again.`);
      if (/outcome unknown/i.test(msg)) stop("open outcome unknown; not retrying. Keep the channel id printed above.");
      if (/recovery failed/i.test(msg)) stop(`open outcome unknown; on-chain recovery failed${preparedId ? " (channel " + preparedId + ")" : ""}; escrow may still be locked. Run the recover workflow with this channel id before spending again.`);
      await sleep(5000);
    }
  }
  stop("no miner completed a paid session");
}

main().catch((e) => stop(String(e && e.message ? e.message : e).slice(0, 300)));
