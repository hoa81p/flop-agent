// FLOP Testnet agent: pay one independent miner for an inference session.
// MAX_FLOP=all spends the whole free balance minus a fee-scaled reserve in one session.
// v6: 2 miners per run (MAX_ATTEMPTS 2), always the largest model first; 420 s to wait for a reply; after a verified reply
//     and a dropped connection 480 s to reconnect and settle; channels left by failed sessions are refunded inside this run
//     (waiting for the chain as long as needed); a refund that fails is handed to the recover workflow (exit 0, UNRESOLVED CHANNELS)
// v5 (after the Dec 4 runtime upgrade made channel opens expensive and variable):
//  - reads the network fee of opening a channel before every paid session and skips when it is
//    above MAX_OPEN_FEE (default 1.3 FLOP), because a failed open still pays the full fee
//  - keeps 1 FLOP (RESERVE_FLOP) as gas for the open and for refund calls, or the open fee + 1.5 x the refund fee + 0.2 FLOP when that is more
//  - never opens below the 3.5 FLOP minimum escrow
//  - stops a run once more than BURN_MAX (default 3 FLOP) was lost to failed attempts
//  - each run looks for up to three miners that recently settled payments on the explorer and only
//    when none is ready it looks at other candidates
//  - remembers miners whose paid session failed and skips them for BAD_HOURS (default 6) hours
//  - re-checks the miner's info-proof right before opening the channel
//  - a dry run also prints the smallest escrow that miners recently settled
//  - low-balance mode: when the balance cannot pay the normal 3.5 escrow, it spends everything except the gas reserve
//  - a dropped connection: wait 120 s for that miner (watching the channel), then leave the channel for one refund at the end of the round
//  - end-of-round refund does not wait more than REFUND_MAX_WAIT_SEC (60) for the chain: a channel that must wait longer goes to the recover workflow
//  - miner search: up to 1200 candidates, all ranked miners get their model checked (PROOF_POOL 400), the whole list is sorted by model size,
//    big models (>= BIG_MODEL_B, 30) get PATIENCE_BIG_SEC (300) before being left and are banned only for hours, not days
//  - fails softly (exit 0) unless a channel has an unknown outcome (exit 1)
import { readFileSync, writeFileSync } from "node:fs";
import { randomBytes } from "node:crypto";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate } from "@polkadot/util-crypto";
import { ApiPromise, WsProvider } from "@polkadot/api";
import * as sdk from "@flop-labs/sdk";

const GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const RPC_HTTP = "https://testnet.flop.network/";
const RPC_WS = "wss://testnet.flop.network";
// Public RPCs (same Testnet, the genesis is checked on every connection). The first is the main one; after a dropped websocket the next connections use the next one.
const RPC_LIST = String(process.env.RPC_URLS || "wss://testnet.flop.network,wss://flop-testnet.api.onfinality.io/public-ws,wss://flop-testnet-rpc.publicnode.com").split(",").map((x) => x.trim()).filter(Boolean);
let rpcIdx = 0;
const rpcNow = () => RPC_LIST[rpcIdx % RPC_LIST.length];
const EXPLORER = "https://testnet.flopscan.io/api/miners/";
const STATE_FILE = ".spend-state.json";
const SEND = process.env.SEND === "true";
const ALL = (process.env.MAX_FLOP || "").trim().toLowerCase() === "all";
const SS58 = /\b5[1-9A-HJ-NP-Za-km-z]{46,47}\b/g;
const SKIP_HOSTS = /(^|\.)(github\.com|githubusercontent\.com|flop\.network|flop\.finance|flopscan\.io|polkadot\.js\.org|x\.com|twitter\.com|discord\.com|t\.me)$/;
const FLOP = 1_000_000_000_000_000_000n;
const EXTRA_RESERVE = 200_000_000_000_000_000n; // 0.2 FLOP on top of 3 x the open fee
// Length of a channel in seconds (the chain counts blocks, about 1.3 s each). A channel that is not served stays locked until its end,
// so a shorter one frees the escrow sooner; a normal session is over in about 30 seconds. Default 1200 as before.
const MAX_DURATION_SEC = Number(process.env.MAX_DURATION_SEC || 1200);
// One run = SPLIT_SESSIONS sessions with different miners that together spend the whole balance. A session without an answer after
// PATIENCE_SEC (or without settlement SETTLE_PATIENCE_SEC after the reply) is left, not waited for: the next one starts at once, and
// the left channels are refunded at the end of the round and the refunded FLOP is spent in the next round. PATIENCE_SEC=0: wait as before.
const SPLIT_SESSIONS = Math.max(1, Math.floor(Number(process.env.SPLIT_SESSIONS || 1)));
const PATIENCE_MS = Number(process.env.PATIENCE_SEC === undefined || process.env.PATIENCE_SEC === "" ? 420 : process.env.PATIENCE_SEC) * 1000;
const SETTLE_MS = Number(process.env.SETTLE_PATIENCE_SEC || 480) * 1000;
const SPLIT_ROUNDS = 3;
// A refund that must wait for the chain (e.g. PendingAck: expireForceOpen is refused before its deadline block) is NOT waited for at the end
// of a round when it would take longer than this many seconds: the channel is handed to the recover workflow instead. 0 = wait as before.
const REFUND_MAX_WAIT_S = Number(process.env.REFUND_MAX_WAIT_SEC || 0);
// Model size in billions of parameters from its slug (qwen3-32b -> 32), 0 when unknown.
const modelSize = (slug) => { const m = String(slug || "").match(/(\d+(?:\.\d+)?)\s*b\b/i); return m ? Number(m[1]) : 0; };
// Big models read a long table slower, so they get more time before the session is left, and a miner that is late is not banned for days.
const BIG_MODEL_B = Number(process.env.BIG_MODEL_B || 30);
const PATIENCE_BIG_MS = Number(process.env.PATIENCE_BIG_SEC || 420) * 1000;
const SHAKY_BELOW = Number(process.env.SHAKY_BELOW || 0.4); // (kept for old settings; the order now uses the health test below)
const HEALTHY_RATIO = Number(process.env.HEALTHY_RATIO || 0.9); // a healthy miner: success ratio at least this ...
const HEALTHY_MIN_PAID = Number(process.env.HEALTHY_MIN_PAID || 3); // ... and at least this many paid sessions in the explorer window
const DROP_WAIT_MS = Number(process.env.DROP_WAIT_SEC || 480) * 1000; // reply already verified, then the connection dropped: wait this long to reconnect and settle, else skip to the next session
const DROP_WAIT_NOREPLY_MS = 120 * 1000; // connection dropped before any verified reply: short wait only
const SESSION_TIMEOUT_MS = Math.min(28 * 60 * 1000, (MAX_DURATION_SEC + 180) * 1000); // give up on one paid session
const MAX_TRIES = 2; // miners tried in one session (one run of this script)
const BUDGET_MS = Number(process.env.BUDGET_MIN || 30) * 60 * 1000; // do not start a new miner after this long
const T0 = Date.now();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// an abandoned session may still fail later in the background: that must not stop the run
process.on("unhandledRejection", (e) => console.log("ignored a late error from an abandoned session:", String(e && e.message ? e.message : e).slice(0, 160)));
const stop = (m) => { console.error("STOP: " + m); process.exit(1); };
const soft = (m) => { console.log("SOFT STOP: " + m); process.exit(0); };
// The polkadot-js library logs "1010: Invalid Transaction: ..." when the network refuses a transaction before accepting it.
// Remember the last such line, so a rejected open (nothing locked) is not mistaken for an unknown outcome.
let rejectedTx = null;
for (const k of ["error", "warn", "log"]) {
  const orig = console[k].bind(console);
  console[k] = (...a) => {
    try {
      const m = a.map(String).join(" ").match(/1010: Invalid Transaction: [^\n]*/);
      if (m) rejectedTx = m[0].slice(0, 120);
    } catch {}
    orig(...a);
  };
}
const hex = (u8) => Buffer.from(u8).toString("hex");
const idHex = (x) => (typeof x === "string" ? x.replace(/^0x/, "") : hex(x));
const fmt = (w) => (Number(w / 10_000_000_000_000n) / 100000).toFixed(5);
const num = (s) => Number(String(s).replace(/,/g, ""));

// The question sent in each paid session. PROMPT (an Actions variable) overrides it; otherwise one of these
// is picked at random, so wallets and runs do not all send the same sentence.
const PROMPTS = [
  "Plan a 7-day study schedule to learn the basics of SQL. For each day give the goals, three exercises with worked solutions, and common mistakes. Reason step by step.",
  "A train leaves city A at 60 km/h and another leaves city B, 450 km away, at 90 km/h toward A, one hour later. Work out when and where they meet, then solve it a second way to check, explaining every step.",
  "Compare quicksort, mergesort and heapsort in detail: time and space complexity, stability, cache behaviour, when each wins. Include pseudocode for each and walk through a small example.",
  "Design a REST API for a library system. List the resources, endpoints, request and response examples, error handling, pagination and authentication, and explain the reasoning behind each choice.",
  "Explain how a transformer language model generates text, from tokenization to attention to sampling. Use a concrete small example and go through each step in detail.",
  "I have 5000 USD to build an emergency fund and pay off a 3000 USD credit card at 24% APR. Compare at least three strategies with calculations for 12 months and recommend one, showing your reasoning.",
  "Write a Python program that parses a CSV of sales, groups by month, and prints a report. Explain each part of the code, then list edge cases and how to test them.",
  "Analyse the pros and cons of microservices versus a monolith for a team of five building an online shop. Consider deployment, testing, cost, scaling and team skills, then give a reasoned recommendation.",
  "Explain public-key cryptography from first principles: the problem it solves, a toy RSA example with small primes worked out by hand, and why it is hard to break.",
  "Create a balanced weekly meal plan for a vegetarian who trains three times a week. Give calories and protein per meal, a shopping list, and explain how you chose the numbers.",
  "Solve step by step: how many ways can 8 people sit around a round table if two of them refuse to sit next to each other? Then generalise to n people and verify with n = 5.",
  "Describe how a blockchain reaches consensus under proof of stake. Walk through a block proposal, attestation and finality with an example, and discuss two attack scenarios and defences.",
];
// The new voucher rule counts the input the miner reads too, so each session sends a big data table (about 16 thousand tokens)
// and asks for an analysis. TABLE_CHARS sets the size of the table in characters. Qwen reads every digit as its own token, so a
// table of numbers costs about 1.7 characters per token: 30000 characters is about 18 thousand tokens, inside a 32 thousand context.
// After a session that got no answer the next table is a quarter smaller (tableScale), in case the table was too big for that miner.
let tableScale = 1;
const TABLE_SCALE_MIN = Math.min(1, Math.max(0.25, Number(process.env.TABLE_SCALE_MIN || 1))); // 1 = never shrink; lower it only to allow shrinking after failures
const TABLE_CHARS = Math.max(2000, Math.floor(Number(process.env.TABLE_CHARS || 30000)));
const buildTable = () => {
  const regions = ["North", "South", "East", "West", "Central"];
  const items = ["widget", "gadget", "sprocket", "gizmo", "bracket", "valve", "sensor", "cable"];
  const rows = ["date,region,product,units,unit_price,discount_pct,returns"];
  let len = rows[0].length;
  let day = 0;
  while (len < TABLE_CHARS * tableScale) {
    const d = new Date(Date.UTC(2026, 0, 1) + (day++ % 365) * 86400000).toISOString().slice(0, 10);
    const r = regions[Math.floor(Math.random() * regions.length)];
    const it = items[Math.floor(Math.random() * items.length)] + "-" + (1 + Math.floor(Math.random() * 9));
    const u = 1 + Math.floor(Math.random() * 400);
    const price = (2 + Math.random() * 98).toFixed(2);
    const disc = Math.floor(Math.random() * 30);
    const ret = Math.floor(Math.random() * Math.max(1, u / 10));
    const row = `${d},${r},${it},${u},${price},${disc},${ret}`;
    rows.push(row);
    len += row.length + 1;
  }
  return rows.join("\n");
};
const pickPrompt = () => {
  const custom = (process.env.PROMPT || "").trim();
  if (custom) return custom;
  return "Here is a sales table in CSV form.\n\n" + buildTable() +
    "\n\nAnalyse it step by step: total revenue per region and per product, the best and worst months, the effect of discounts and returns, " +
    "any anomalies you notice, and three concrete recommendations. Show your calculations and explain your reasoning.";
};

// Miners that failed or were slow are remembered between runs (the workflow restores and saves this file).
//  - kind "fail": a failed session, skipped for BAD_HOURS (default 6) hours
//  - kind "slow": no acknowledgement, or a reply slower than SLOW_SECONDS (default 600) seconds, skipped for SLOW_DAYS (default 3) days
const BAD_FILE = ".bad-miners.json";
const BAD_MS = Number(process.env.BAD_HOURS || 6) * 3600 * 1000;
const SLOW_MS = Number(process.env.SLOW_DAYS || 3) * 86400 * 1000;
const SLOW_SECS = Number(process.env.SLOW_SECONDS || 600);
const badKey = (c) => c.miner + "|" + c.endpoint;
const ttlOf = (e) => (e.kind === "slow" ? SLOW_MS : BAD_MS);
function loadBad() {
  try {
    const raw = JSON.parse(readFileSync(BAD_FILE, "utf8"));
    const out = {};
    for (const [k, v] of Object.entries(raw || {})) {
      const e = typeof v === "number" ? { t: v, kind: "fail" } : v; // the first version stored a plain time
      if (e && Number(e.t) && Date.now() - Number(e.t) < ttlOf(e)) out[k] = e;
    }
    return out;
  } catch { return {}; }
}
// Channels whose refund must wait for the chain (a few minutes): kept here and refunded by a later pass of the same job, so nobody idles.
const PENDING_FILE = ".pending-channels.json";
const NOWAIT = process.env.REFUND_NOWAIT === "1";   // do not wait for the chain: refund only what is ready, keep the rest
const DRAIN_ONLY = process.env.DRAIN_ONLY === "1";  // only refund the pending channels (waiting as long as needed), then exit
function loadPending() { try { const a = JSON.parse(readFileSync(PENDING_FILE, "utf8")); return Array.isArray(a) ? a : []; } catch { return []; } }
function savePending(a) { try { writeFileSync(PENDING_FILE, JSON.stringify(a)); } catch {} }
const nc = (x) => "0x" + String(x).replace(/^0x/i, "").toLowerCase();
function addPending(cid0, verified, waitS) {
  const cid = nc(cid0);
  const a = loadPending();
  const i = a.findIndex((x) => x.cid === cid);
  const due = waitS ? Date.now() + waitS * 1000 : 0;
  if (i < 0) a.push({ cid, verified: !!verified, t: Date.now(), dueAt: due });
  else { a[i] = { ...a[i], verified: !!verified || a[i].verified, dueAt: due || a[i].dueAt }; }
  savePending(a);
}
function setDue(cid, waitS) { savePending(loadPending().map((x) => (x.cid === cid ? { ...x, dueAt: Date.now() + waitS * 1000 } : x))); }
function dropPending(cid0) { const cid = nc(cid0); savePending(loadPending().filter((x) => x.cid !== cid)); }
async function drainPending(pair, failedOut) {
  for (const p of loadPending()) {
    // not due yet: do not even connect, the pass goes on with its sessions; the channel is refunded when its time has come
    if (NOWAIT && p.dueAt && p.dueAt - Date.now() > 20000) { console.log(`pending channel ${p.cid}: due in about ${Math.round((p.dueAt - Date.now()) / 1000)}s`); continue; }
    const st = await channelName(p.cid);
    const closed = st === "none" || (st && /Closed|Settled/i.test(st));
    const o = { maxWaitS: NOWAIT ? 20 : REFUND_MAX_WAIT_S };
    const r = closed ? "gone" : await selfRecover(pair, p.cid, o);
    if (r === "pending") { if (o.waitS) setDue(p.cid, o.waitS); console.log(`pending channel ${p.cid}: the chain does not allow the refund yet`); continue; }
    dropPending(p.cid);
    if (r === "failed") { failedOut.push(p.cid); console.log(`pending channel ${p.cid}: the refund failed`); continue; }
    console.log(`pending channel ${p.cid}: ${r}; its escrow is back in the wallet${p.verified ? " (the reply was verified earlier)" : ""}`);
  }
}
// The public RPC sometimes closes the websocket (1006) in the middle of a session. That is not the miner's fault.
let wsDrops = 0;
let KEEP_API = null;
setInterval(() => { try { if (KEEP_API && KEEP_API.isConnected) KEEP_API.rpc.chain.getFinalizedHead().catch(() => {}); } catch {} }, 15000).unref();
function markBad(c, kind = "fail", secs = null) {
  const b = loadBad();
  const prev = b[badKey(c)];
  if (prev && prev.kind === "slow" && kind === "fail") return; // keep the longer memory
  b[badKey(c)] = { t: Date.now(), kind, secs };
  try { writeFileSync(BAD_FILE, JSON.stringify(b)); } catch {}
}

function parseFlop(s) {
  if (!/^\d+(\.\d{1,18})?$/.test(s)) stop("an amount setting is not a valid number");
  const [a, b = ""] = s.split(".");
  return BigInt(a + b.padEnd(18, "0"));
}

const MAX_FEE = parseFlop((process.env.MAX_OPEN_FEE || "1.3").trim()); // highest acceptable open fee
const MIN_ESCROW = parseFlop((process.env.MIN_ESCROW || "1").trim()); // smallest escrow this agent opens (vouchers follow compute, not escrow)
const MAX_TOKENS_FIXED = process.env.MAX_TOKENS ? Math.max(64, Math.floor(Number(process.env.MAX_TOKENS))) : 0; // long answers = more compute = more vouchers
// default: 4096 tokens for models under the big-model size, 2048 for the big ones (they are slower and a miner's turn deadline is about 60 s)
function maxTokensFor(slug) { return MAX_TOKENS_FIXED || (modelSize(slug) >= BIG_MODEL_B ? 2048 : 4096); }
// How the channel is opened: "offer" = the miner's own signed offer (it agreed before anything is paid; no PendingAck wait), "force" = the old force-open.
// Default "force": the SDK refuses offer mode together with this agent's recovery hook (onPrepared), and without that hook a failed session could leave a channel nobody can find to refund.
// "offer" stays available (OPEN_VIA=offer); if the SDK refuses it, the job falls back to force by itself.
const OPEN_VIA = String(process.env.OPEN_VIA || "force").toLowerCase() === "offer" ? "offer" : "force";
// Offer indexers, tried in this order when one has no usable offer (that costs nothing: no channel is submitted)
let OFFER_OFF = false; // set when the SDK refuses offer mode with this agent's options: every later session uses force (remembered for the job in a file)
try { if (readFileSync(".offer-off", "utf8")) OFFER_OFF = true; } catch {}
const INDEXERS = String(process.env.INDEXER_URLS || "https://flopmesh.com,https://mailbox.testnet.flop.network,https://flop.tensormesh.app").split(",").map((x) => x.trim()).filter(Boolean);
const BURN_MAX = parseFlop((process.env.BURN_MAX || "3").trim()); // most FLOP a run may lose to failed attempts
const REFUND_FEE_MIN = MAX_FEE + MAX_FEE / 4n; // free FLOP needed for one refund call
// FLOP that always stays in the wallet as gas: RESERVE_FLOP (default 1), or the open fee + 1.5 x the refund fee + 0.2 FLOP when that is more
// The SDK refuses to open a channel above a 50x fee multiplier by default (maxFeeMultiplierRaw overrides it).
// The chain itself caps the multiplier at 100x, so MAX_FEE_MULTIPLIER defaults to 100; MAX_OPEN_FEE still limits the real fee.
const FEE_SCALE = typeof sdk.FEE_MULTIPLIER_SCALE === "bigint" ? sdk.FEE_MULTIPLIER_SCALE : 10n ** 18n;
const MAX_MULT = Number(process.env.MAX_FEE_MULTIPLIER || 100); // 100 = the chain's own maximum, so the run never waits for a cheaper network; set e.g. 60 to wait when fees are very high
const FEE_CEIL_RAW = (BigInt(Math.round(MAX_MULT * 1000)) * FEE_SCALE) / 1000n;
const multOf = async (api) => {
  try {
    const v = await api.query.transactionPayment.nextFeeMultiplier();
    return Number(v.toBigInt() / 10n ** 15n) / 1000 * (Number(10n ** 18n) / Number(FEE_SCALE));
  } catch { return null; }
};
const RESERVE_MIN = parseFlop((process.env.RESERVE_FLOP || "1").trim());
// What a refund call costs (quoted before every open). The reserve must cover the open fee plus RECOVERY_SAFETY (default 1.5) times this.
// If a refund still costs more than what is left, the escrow stays locked and the recover workflow can run later, when fees are lower.
let REC_FEE = 0n;
const SAFETY_X100 = BigInt(Math.round(Number(process.env.RECOVERY_SAFETY || 1.5) * 100));
const reserveFor = (fee) => {
  const open = fee === null ? MAX_FEE : fee;
  const rec = REC_FEE > open ? REC_FEE : open; // never assume the refund is cheaper than the open
  const byFee = open + (rec * SAFETY_X100) / 100n + EXTRA_RESERVE;
  return byFee > RESERVE_MIN ? byFee : RESERVE_MIN;
};
// Low-balance mode: when the balance is too small for the normal escrow, spend everything except the gas reserve (1 FLOP by default)
// By default it starts as soon as the free balance cannot pay the normal escrow plus the fee reserve;
// set LOW_BALANCE_BELOW (for example 1) to use a fixed limit instead.
const LOW_BELOW = process.env.LOW_BALANCE_BELOW ? parseFlop(process.env.LOW_BALANCE_BELOW.trim()) : null;
const LOW_MIN = parseFlop((process.env.LOW_MIN_ESCROW || "0.8").trim()); // smallest escrow worth opening in this mode

async function connect() {
  // one provider that knows every endpoint: after a drop the library reconnects to the next one by itself
  const start = rpcIdx % RPC_LIST.length;
  const provider = new WsProvider(RPC_LIST.length > 1 ? [...RPC_LIST.slice(start), ...RPC_LIST.slice(0, start)] : RPC_LIST[0], 2500, {}, 20000);
  provider.on("disconnected", () => { wsDrops++; });
  let timer;
  try {
    return await Promise.race([
      ApiPromise.create({ provider }).then((a) => { KEEP_API = a; return a; }),
      new Promise((_, rej) => { timer = setTimeout(() => rej(new Error("websocket connect timeout")), 60000); }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

// A fresh websocket, retried a few times. Returns null when the public RPC does not answer.
async function freshApi(old) {
  try { if (old) await old.disconnect(); } catch {}
  for (let k = 0; k < 3; k++) {
    try {
      const a = await connect();
      if (a.genesisHash.toHex() !== GENESIS) stop("connected chain is not Testnet");
      return a;
    } catch (e) {
      console.log("connect failed:", String(e && e.message ? e.message : e).slice(0, 120));
      if (RPC_LIST.length > 1) { rpcIdx++; console.log(`trying ${rpcNow()} next`); }
      await sleep(5000);
    }
  }
  return null;
}

async function freeOf(api, address) {
  return (await api.query.system.account(address)).data.free.toBigInt();
}

// The network fee of opening a channel right now, estimated from the runtime for the same call
// the SDK uses (computeChannel.forceOpen). Returns null when it cannot be read.
// Fee of the refund calls, quoted with a dummy channel id (the fee depends on the call, not on the id). 0n if it cannot be read.
// Only the two calls that give the escrow back count: expireForceOpen (no acknowledgement) and timeout (an open channel that ran out).
// finalize is quoted for the log only: it belongs to a channel that is settling, and it may be much heavier.
let REC_NOTE = "";
async function refundFee(api, pair) {
  let best = 0n;
  const parts = [];
  for (const call of ["expireForceOpen", "timeout", "finalize"]) {
    try {
      const fn = api.tx.computeChannel && api.tx.computeChannel[call];
      if (!fn) continue;
      const f = (await fn("0x" + "00".repeat(32)).paymentInfo(pair)).partialFee.toBigInt();
      parts.push(`${call} ${fmt(f)}`);
      if (call !== "finalize" && f > best) best = f;
    } catch {}
  }
  REC_NOTE = parts.join(", ");
  return best;
}

async function openFee(api, pair) {
  try {
    const call = api.tx.computeChannel && api.tx.computeChannel.forceOpen;
    if (!call) return null;
    // a.type is a string-like value (not a numeric lookup id), so build each default argument from its type name
    const args = call.meta.args.map((a) => api.registry.createType(a.type.toString()));
    const info = await call(...args).paymentInfo(pair.address);
    return info.partialFee.toBigInt();
  } catch (e) {
    console.log("open fee estimate failed:", String(e && e.message ? e.message : e).slice(0, 160));
    return null;
  }
}

// Refund an escrow ourselves on a fresh connection (the refund calls are permissionless).
// Returns "recovered", "gone" (already closed or refunded) or "failed".
// Seconds per block, measured over the last 100 blocks (they are not one second apart). 1.5 when it cannot be measured.
async function blockSeconds(a) {
  try {
    const best = (await a.rpc.chain.getHeader()).number.toNumber();
    const [h1, h0] = await Promise.all([a.rpc.chain.getBlockHash(best), a.rpc.chain.getBlockHash(best - 100)]);
    const [t1, t0] = await Promise.all([(await a.at(h1)).query.timestamp.now(), (await a.at(h0)).query.timestamp.now()]);
    const sec = Number(t1.toBigInt() - t0.toBigInt()) / 1000 / 100;
    if (sec > 0.2 && sec < 20) return sec;
  } catch {}
  return 1.5;
}

async function selfRecover(pair, channelHex, opts = {}) {
  const id = "0x" + String(channelHex).replace(/^0x/, "");
  for (let k = 0; k < 6; k++) {
    let a = null;
    try {
      a = await connect();
      const head = await a.rpc.chain.getFinalizedHead();
      const header = await a.rpc.chain.getHeader(head);
      const finalized = header.number.toNumber();
      const bestNum = (await a.rpc.chain.getHeader()).number.toNumber(); // the refund call is judged at the newest block, not the finalized one
      const at = await a.at(head);
      const ch = await at.query.computeChannel.channels(id);
      if (ch.isNone) { await a.disconnect(); return "gone"; }
      const human = ch.unwrap().toHuman();
      const sf = human && human.state;
      const name = typeof sf === "string" ? sf : Object.keys(sf || {})[0] || JSON.stringify(human);
      if (/Closed|Settled/i.test(name)) { await a.disconnect(); return "gone"; }
      let call = null;
      let deadline = 0;
      if (/PendingAck/i.test(name)) { call = "expireForceOpen"; deadline = num(sf && sf.PendingAck && sf.PendingAck.ackDeadline); }
      else if (/Settling/i.test(name)) { call = "finalize"; }
      else if (/Open/i.test(name)) { call = "timeout"; deadline = num(human.openedAt) + num(human.sla && human.sla.maxDuration); }
      if (!call) { await a.disconnect(); return "failed"; }
      if (deadline && bestNum <= deadline + 2) {
        const bs = await blockSeconds(a);
        const waitS = Math.min(Math.ceil((deadline + 3 - bestNum) * bs) + 8, 1500);
        if (opts.maxWaitS > 0 && waitS > opts.maxWaitS) {
          opts.waitS = waitS; // the caller keeps the due time of this channel
          console.log(`channel is ${name}: the refund (${call}) is possible only in about ${waitS}s (block ${deadline}); not waiting here, the recover workflow takes it`);
          await a.disconnect();
          return "pending";
        }
        console.log(`channel is ${name}: waiting ${waitS}s (about ${bs.toFixed(2)}s per block, block ${bestNum} now) for block ${deadline} before calling ${call}`);
        await a.disconnect();
        await sleep(waitS * 1000);
        continue;
      }
      if (!a.tx.computeChannel || !a.tx.computeChannel[call]) { await a.disconnect(); return "failed"; }
      const free = await freeOf(a, pair.address);
      const tx = a.tx.computeChannel[call](id);
      let need = REFUND_FEE_MIN; // used only when the fee of this call cannot be estimated
      try {
        const fee = (await tx.paymentInfo(pair)).partialFee.toBigInt();
        need = fee + fee / 4n;
      } catch {}
      if (free < need) {
        console.log(`not enough free FLOP for the refund fee (have ${fmt(free)}, need about ${fmt(need)})`);
        await a.disconnect();
        return "failed";
      }
      await Promise.race([
        new Promise((resolve, reject) => {
          tx.signAndSend(pair, ({ status, dispatchError }) => {
            if (dispatchError) {
              let msg = String(dispatchError);
              if (dispatchError.isModule) {
                const d = a.registry.findMetaError(dispatchError.asModule);
                msg = `${d.section}.${d.name}`;
              }
              reject(new Error(msg));
            } else if (status.isFinalized) {
              resolve();
            }
          }).catch(reject);
        }),
        new Promise((_, rej) => setTimeout(() => rej(new Error("finalization timeout")), 300000)),
      ]);
      console.log("refund call finalized:", call);
      await a.disconnect();
      return "recovered";
    } catch (e) {
      console.log("self-recovery attempt failed:", String(e && e.message ? e.message : e).slice(0, 200));
      try { if (a) await a.disconnect(); } catch {}
      await sleep(10000);
    }
  }
  return "failed";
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
  return [...pairs.values()].slice(0, 1200);
}

async function pool(items, n, fn) {
  const out = [];
  let i = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (i < items.length) { const k = i++; out[k] = await fn(items[k]); }
  }));
  return out;
}

function shuffle(a) {
  const b = [...a];
  for (let i = b.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [b[i], b[j]] = [b[j], b[i]];
  }
  return b;
}

// Health from the explorer: settled sessions, failed or refunded ones, and how recent the last settle is.
async function rank(c) {
  const r = await http(EXPLORER + c.miner, null, 8000, 600000);
  const j = r.json;
  if (r.status !== 200 || !j) return null;
  if (j.isActive === false || j.blacklisted === true) return null;
  const now = Date.now();
  const cutoff = now - 6 * 3600 * 1000;
  const allSessions = j?.work?.recentSessions || [];
  const sessions = allSessions.filter((s) => {
    const t = Date.parse(s.updatedAt || s.openedAt || "");
    return Number.isNaN(t) || t >= cutoff;
  });
  const paidS = sessions.filter((s) => s.paymentStatus === "PAID");
  if (!paidS.length) return null;
  const bad = sessions.filter((s) =>
    /REFUND|TIMEOUT|TIMED|FAIL|EXPIR|CANCEL/i.test(String(s.paymentStatus || "") + " " + String(s.status || ""))).length;
  let last = 0;
  for (const s of paidS) {
    const t = Date.parse(s.updatedAt || s.openedAt || "");
    if (!Number.isNaN(t) && t > last) last = t;
  }
  const ageMin = last ? (now - last) / 60000 : 9999;
  const ratio = paidS.length / (paidS.length + bad);
  let minEscrow = 0n;
  const es = paidS.map((s) => { try { return BigInt(String(s.escrow).split(".")[0]); } catch { return null; } })
    .filter((x) => x !== null);
  if (es.length) minEscrow = es.reduce((a, b) => (a < b ? a : b));
  // For the log: how many sessions the explorer lists and how far back they go (shows if failed ones can fall out of the list)
  let oldest = now;
  for (const s of allSessions) {
    const t = Date.parse(s.updatedAt || s.openedAt || "");
    if (!Number.isNaN(t) && t < oldest) oldest = t;
  }
  const seen = allSessions.length;
  const spanH = ((now - oldest) / 3600000).toFixed(1);
  const isBadS = (x) => /REFUND|TIMEOUT|TIMED|FAIL|EXPIR|CANCEL/i.test(String(x.paymentStatus || "") + " " + String(x.status || ""));
  const tOf = (x) => Date.parse(x.updatedAt || x.openedAt || "") || 0;
  const fin10 = allSessions.filter((x) => x.paymentStatus === "PAID" || isBadS(x)).sort((a, b) => tOf(b) - tOf(a)).slice(0, 10);
  const recent10Bad = fin10.filter(isBadS).length;
  return { ...c, paid: paidS.length, bad, ratio, ageMin, minEscrow, seen, spanH, recent10Bad, score: paidS.length * ratio };
}

async function proof(c) {
  const challenge = randomBytes(32).toString("hex");
  const r = await http(c.endpoint + "/session/info-proof", { challenge }, 10000, 16384);
  const p = r.json?.proof || r.json;
  const slug = p?.model_identity?.requested_slug;
  if (r.status !== 200 || typeof slug !== "string" || !slug) return null;
  const ready = r.json?.ready ?? p?.ready;
  if (ready === false) return null; // the miner says it is not ready
  return { ...c, slug, _info: r.json };
}

// A status field that says "not connected / not synced / not ready" in the miner's answer.
function offlineFlag(o, depth = 0) {
  if (!o || typeof o !== "object" || depth > 2) return null;
  for (const [k, v] of Object.entries(o)) {
    if (v === false && /connect|sync|online|healthy|ready|alive/i.test(k)) return k;
    if (v && typeof v === "object") { const f = offlineFlag(v, depth + 1); if (f) return f; }
  }
  return null;
}
// Right before a channel is opened: the miner must answer TWICE, a few seconds apart, quickly and without any "not ready" flag.
const LIVE_GAP_MS = Number(process.env.LIVE_GAP_SEC || 3) * 1000;
const LIVE_MAX_MS = Number(process.env.LIVE_MAX_MS || 6000);
async function liveCheck(c) {
  let last = null;
  for (let i = 0; i < 2; i++) {
    const t = Date.now();
    const p = await proof(c);
    const ms = Date.now() - t;
    if (!p) { console.log(`live check ${i + 1}/2: ${c.miner.slice(0, 8)}... gave no valid answer`); return null; }
    const flag = offlineFlag(p._info);
    if (flag) { console.log(`live check ${i + 1}/2: ${c.miner.slice(0, 8)}... reports ${flag}=false`); return null; }
    if (ms > LIVE_MAX_MS) { console.log(`live check ${i + 1}/2: ${c.miner.slice(0, 8)}... answered in ${ms} ms (limit ${LIVE_MAX_MS})`); return null; }
    last = p;
    if (i === 0) await sleep(LIVE_GAP_MS);
  }
  return last;
}

// The miner's own signed offer, asked for right now: proves it is up and takes sessions (a busy miner answers 503) and tells the escrow it wants.
async function fetchOffer(c) {
  const r = await http(c.endpoint + "/session/offer", {}, 10000, 65536);
  const j = r.json;
  const why = j && (j.error || j.reason || j.message);
  const reason = r.status === 0 ? "no connection or no answer" : `HTTP ${r.status}${why ? " " + String(why).slice(0, 60) : ""}`;
  if (r.status !== 200 || !j) return { offer: null, reason };
  // the answer may come in a few shapes; take the offer from wherever it is
  const o = (j.offer && typeof j.offer === "object" ? j.offer : null) || (Array.isArray(j.data) && j.data[0] && j.data[0].offer) || (j.data && j.data.offer) || (j.minEscrow != null ? j : null);
  if (!o || o.minEscrow == null) return { offer: null, unparsable: true, reason: `HTTP 200 but unknown shape (keys: ${Object.keys(j).slice(0, 8).join(",")})` };
  let minEscrow = 0n;
  try { const v = String(o.minEscrow).replace(/,/g, "").trim(); minEscrow = v.includes(".") ? parseFlop(v) : BigInt(v); } catch {}
  if (minEscrow <= 0n) return { offer: null, unparsable: true, reason: `HTTP 200 but minEscrow not readable (${String(o.minEscrow).slice(0, 30)})` };
  const maxDuration = Number(o.maxDuration || o.maxDurationSeconds || 0) || 0;
  return { offer: { minEscrow, maxDuration }, reason: "ok" };
}

async function capacityOk(api, miner) {
  try {
    const fn = sdk.computeChannel && sdk.computeChannel.readMinerCapacity;
    if (typeof fn !== "function") return true;
    const head = await api.rpc.chain.getFinalizedHead();
    const cap = await fn(api, miner, head.toHex());
    if (cap && cap.fits === false) {
      console.log(`skipping ${miner.slice(0, 8)}...: no free capacity (${cap.reason || "does not fit"})`);
      return false;
    }
  } catch {
    // unknown: do not block the miner
  }
  return true;
}

// Reads a channel's state from finalized storage on a fresh connection.
// Returns "none" (no such channel), the state name (Open, PendingAck, Settling, Closed, ...) or null when unreadable.
async function channelName(id) {
  let a = null;
  try {
    a = await connect();
    const head = await a.rpc.chain.getFinalizedHead();
    const at = await a.at(head);
    const ch = await at.query.computeChannel.channels(id);
    if (ch.isNone) return "none";
    const human = ch.unwrap().toHuman();
    const sf = human && human.state;
    return typeof sf === "string" ? sf : Object.keys(sf || {})[0] || "unknown";
  } catch {
    return null;
  } finally {
    try { if (a) await a.disconnect(); } catch {}
  }
}

// One paid session. Returns { ok: true, result } or { ok: false }.
// A channel with an unknown outcome stops the whole run with exit 1.
async function runOne(api, pair, c, esc, label, opts = {}) {
  let preparedId = null;
  let verified = false;
  let verifiedSecs = null;
  const t0 = Date.now();
  const el = () => `[+${Math.round((Date.now() - t0) / 1000)}s]`; // time since this session started, to see where the minutes go
  const timer = { id: null };
  let abortFn;
  const abortP = new Promise((_, rej) => { abortFn = rej; });
  const patienceTimers = [];
  const clearPatience = () => { patienceTimers.forEach(clearTimeout); patienceTimers.length = 0; };
  if (opts.patienceMs > 0) patienceTimers.push(setTimeout(() => abortFn(new Error("patience")), opts.patienceMs));
  try {
    const userText = pickPrompt();
    console.log(`${label} question (${userText.length} characters): ${userText.slice(0, 160).replace(/\n/g, " ")} ...`);
    const chat = {
      version: "flop.chat-turn.v2",
      model: c.slug,
      messages: [
        { role: "system", content: "Think carefully and answer thoroughly. Reason step by step and give a complete, detailed answer." },
        { role: "user", content: userText },
      ],
      max_tokens: maxTokensFor(c.slug),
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
        via: opts.via || "force",
        ...(opts.indexerUrl ? { indexerUrl: opts.indexerUrl } : {}),
        ...((opts.via || "force") === "force" ? { maxDurationSeconds: opts.maxDurationSec || MAX_DURATION_SEC } : {}), // offer mode: the lock is the offer's own window
        maxFeeMultiplierRaw: FEE_CEIL_RAW,
        onPrepared: async (intent) => {
          preparedId = idHex(intent.channelId);
          addPending(preparedId, false, 0); // written down at once: if the job dies, the safety net hands it to recover
          console.log(`${label} channel prepared ${el()}:`, preparedId);
        },
        onVerified: async () => { verified = true; verifiedSecs = Math.round((Date.now() - t0) / 1000); console.log(`${label} reply verified ${el()}`); clearPatience(); if (opts.settleMs > 0) patienceTimers.push(setTimeout(() => abortFn(new Error("settle patience")), opts.settleMs)); },
      }),
      new Promise((_, rej) => { timer.id = setTimeout(() => rej(new Error("session timeout")), SESSION_TIMEOUT_MS); }),
      abortP,
    ]);
    clearTimeout(timer.id);
    clearPatience();
    return { ok: true, result, verifiedSecs };
  } catch (e) {
    clearTimeout(timer.id);
    clearPatience();
    const msg = String(e?.message || e).slice(0, 300);
    console.log(`${label} session failed ${el()}:`, msg);
    if (msg === "patience" || msg === "settle patience") {
      // No answer in time: leave the channel (it is refunded at the end of the round) and go on with the next miner at once.
      if (!preparedId) return { ok: false, msg, noBlame: true, verifiedSecs };
      const cid0 = "0x" + preparedId.replace(/^0x/, "");
      console.log(`${label} gave up waiting ${el()} (${msg}); channel ${cid0} is left for the refund at the end of the round`);
      return { ok: false, deferred: true, cid: cid0, verified, verifiedSecs, msg };
    }
    if (!preparedId && /durable direct sessions require via=force/i.test(msg)) return { ok: false, msg, noBlame: true, noCost: true, needForce: true };
    // offer mode: no usable signed offer (used up, expired, ...): no channel was submitted, so this costs nothing and says nothing about the miner
    if (!preparedId && /no channel was submitted|no live signed offer/i.test(msg)) return { ok: false, msg, noBlame: true, noCost: true };
    if (/fee multiplier .*exceeds ceiling/i.test(msg)) {
      // A network-wide condition (the fee multiplier is above the SDK's ceiling), not a miner problem.
      soft(`the chain fee multiplier is above the ceiling the SDK accepts (${msg.slice(msg.indexOf("chain fee multiplier"), msg.indexOf("chain fee multiplier") + 70)}); this is not the miner's fault, so no miner is marked as failed. Waiting, the next try is automatic.`);
    }
    if (rejectedTx && /outcome unknown/i.test(msg)) {
      // The network refused the transaction before accepting it: nothing was locked, and it is not the miner's fault.
      // It can happen once and then work on the next try (a log showed that), so carry on with the next miner.
      console.log(`the network rejected the open transaction before accepting it (${rejectedTx}); nothing was locked; the miner is not marked as failed`);
      rejectedTx = null;
      return { ok: false, msg, noBlame: true };
    }
    if (msg === "session timeout") {
      // 28 minutes without an end: read the channel and refund it here, then go on with the next miner.
      if (!preparedId) stop("open outcome unknown; the session timed out before a channel was prepared; not retrying. Check the explorer before running again.");
      const cid = "0x" + preparedId.replace(/^0x/, "");
      console.log(`session timed out; checking channel ${cid} and refunding it when it is still open...`);
      const st = await channelName(cid);
      console.log("channel state:", st === null ? "unreadable" : st);
      if (opts.defer && !(st === "none" || (st && /Closed|Settled/i.test(st)))) return { ok: false, deferred: true, cid, verified, verifiedSecs, msg };
      const r = st === "none" || (st && /Closed|Settled/i.test(st)) ? "gone" : await selfRecover(pair, cid);
      if (r === "failed") stop(`open outcome unknown; the session timed out and the channel could not be checked or refunded (channel ${cid}); escrow may still be locked. The recover workflow takes over.`);
      console.log("channel check result:", r);
      if (r === "gone" && verified) {
        console.log("the channel is closed and the reply was verified, so the session counts as paid");
        return { ok: true, verifiedSecs, result: { channelId: cid, settleTx: "(settled after a timeout)", reply: "(reply verified before the timeout)" } };
      }
      return { ok: false, msg, verifiedSecs };
    }
    if (/outcome unknown/i.test(msg)) {
      // The connection may simply have dropped. Read the channel on a fresh connection instead of giving up.
      const m = String(e?.message || e).match(/0x[0-9a-fA-F]{64}/);
      const cid = m ? m[0] : preparedId ? "0x" + preparedId.replace(/^0x/, "") : null;
      if (!cid) stop("open outcome unknown; no channel id was captured; not retrying. Look for the channel id in the log above.");
      // The connection dropped: wait for THIS miner for up to DROP_WAIT_MS (120 s) and watch the channel (it may settle by itself).
      // Do not skip to the next miner at once and do not call the refund here; a channel still open after the wait is left for the
      // single refund at the end of the round.
      const dropWaitMs = verified ? DROP_WAIT_MS : DROP_WAIT_NOREPLY_MS;
      console.log(`outcome unknown${verified ? " (reply already verified)" : ""}; waiting up to ${dropWaitMs / 1000}s for channel ${cid} to settle on a fresh connection...`);
      let state = null;
      const dropStart = Date.now();
      let k = 0;
      while (Date.now() - dropStart < dropWaitMs) {
        await sleep(Math.min(20000, Math.max(1000, dropWaitMs - (Date.now() - dropStart))));
        state = await channelName(cid);
        k++;
        console.log(`channel state check ${k} [+${Math.round((Date.now() - dropStart) / 1000)}s]:`, state === null ? "unreadable" : state);
        if (state === "none" || (state && /Closed|Settled/i.test(state))) break;
      }
      let r;
      if (state === "none" || (state && /Closed|Settled/i.test(state))) r = "gone";
      else if (opts.defer) {
        console.log(`${label} channel ${cid} is still not closed after ${dropWaitMs / 1000}s; skipping to the next session, the channel is refunded at the end of the run`);
        return { ok: false, deferred: true, cid, verified, verifiedSecs, msg };
      }
      else r = await selfRecover(pair, cid);
      if (r === "failed") stop(`open outcome unknown; the channel could not be checked or refunded (channel ${cid}); escrow may still be locked. Run the recover workflow with this channel id before spending again.`);
      console.log("channel check result:", r);
      if (r === "gone" && verified) {
        console.log("the channel is closed and the reply was verified before the connection dropped, so the session counts as paid");
        return { ok: true, verifiedSecs, result: { channelId: cid, settleTx: "(settled while reconnecting)", reply: "(reply verified before the connection dropped)" } };
      }
      return { ok: false, msg, verifiedSecs };
    }
    if (/recovery failed/i.test(msg)) {
      if (!preparedId) stop("open outcome unknown; on-chain recovery failed and no channel id was captured; run the recover workflow with the channel id from the log.");
      if (opts.defer) return { ok: false, deferred: true, cid: "0x" + preparedId.replace(/^0x/, ""), verified, verifiedSecs, msg };
      console.log("the SDK could not refund the escrow; trying our own refund on a fresh connection...");
      const r = await selfRecover(pair, preparedId);
      if (r === "failed") stop(`open outcome unknown; on-chain recovery failed (channel ${preparedId}); escrow may still be locked. Run the recover workflow with this channel id before spending again.`);
      console.log("refund result:", r);
    }
    return { ok: false, msg, verifiedSecs };
  }
}

async function main() {
  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  console.log("Wallet address:", pair.address);

  if (DRAIN_ONLY) {
    const f = [];
    await drainPending(pair, f);
    const ids = [...new Set([...f, ...loadPending().map((x) => x.cid)])];
    if (ids.length) console.log(`UNRESOLVED CHANNELS: ${ids.join(" ")}`); else console.log("DRAIN OK: no channel left");
    savePending([]);
    process.exit(0);
  }

  const minSpend = parseFlop(process.env.MIN_FLOP || "0.5");
  const normalNeed = minSpend > MIN_ESCROW ? minSpend : MIN_ESCROW;
  const isLow = (free, fee) => (LOW_BELOW !== null ? free < LOW_BELOW : free < normalNeed + reserveFor(fee));

  let g;
  for (let k = 0; k < 4; k++) {
    g = await http(RPC_HTTP, { jsonrpc: "2.0", id: 1, method: "chain_getBlockHash", params: [0] }, 15000);
    if (g.json?.result) break;
    console.log("RPC genesis check got no answer, retrying...");
    await sleep(5000);
  }
  if (!g.json?.result) soft("RPC did not answer the genesis check; try again later (nothing was paid)");
  if (g.json.result !== GENESIS) stop("RPC block 0 does not match the Testnet genesis");

  let api = await freshApi(null);
  if (!api) soft("could not open a websocket to the RPC; try again later (nothing was paid)");

  // 1) the fee rule: skip when opening a channel costs more than the limit
  const fee0 = await openFee(api, pair);
  console.log(`network open fee now: ${fee0 === null ? "unknown" : fmt(fee0) + " FLOP"} (limit ${fmt(MAX_FEE)} FLOP)`);
  REC_FEE = await refundFee(api, pair);
  console.log(`refund call fee now: ${REC_FEE === 0n ? "unknown (the open fee is used instead)" : fmt(REC_FEE) + " FLOP"} [${REC_NOTE}]; gas reserve: ${fmt(reserveFor(fee0))} FLOP`);
  if (fee0 === null) soft("cannot read the network open fee, so nothing is paid (the fee limit cannot be checked)");
  {
    // at a very high fee multiplier sessions mostly fail, and each failure costs the open fee plus the refund fee: wait instead of paying that
    const mult0 = await multOf(api);
    if (mult0 !== null) console.log(`fee multiplier now: ${mult0.toFixed(1)}x (ceiling ${MAX_MULT}x)`);
    if (SEND && mult0 !== null && mult0 > MAX_MULT) {
      soft(`the network fee multiplier is above the ceiling (${mult0.toFixed(1)}x > ${MAX_MULT}x; one failed session would cost about ${fmt(fee0 + REC_FEE)} FLOP); nothing is opened, waiting for a cheaper network`);
    }
  }
  const feeOk = fee0 <= MAX_FEE;
  if (!feeOk) {
    if (SEND) soft(`network open fee ${fmt(fee0)} FLOP is above the limit ${fmt(MAX_FEE)} FLOP; skipping`);
    console.log("CHECK: the fee is above the limit, so a real run would skip now (the check continues)");
  }

  // 2) the balance rule: escrow of at least the miners' minimum plus a fee-scaled reserve
  const free0 = await freeOf(api, pair.address);
  const lowMode = isLow(free0, fee0);
  const needEscrow = lowMode ? LOW_MIN : normalNeed;
  const reserve0 = reserveFor(fee0);
  if (lowMode) console.log(`LOW-BALANCE MODE: free FLOP is too small for the normal escrow; everything except ${fmt(reserve0)} FLOP goes into escrow`);
  console.log(`free FLOP: ${fmt(free0)} (reserve for fees: ${fmt(reserve0)})`);
  const needTotal = needEscrow + reserve0;
  console.log(`CHECK: free ${fmt(free0)} FLOP; a session needs at least ${fmt(needTotal)} FLOP (escrow ${fmt(needEscrow)} + fee reserve ${fmt(reserve0)}); ${free0 >= needTotal ? "balance is enough" : "short by " + fmt(needTotal - free0) + " FLOP"}`);
  let escrow;
  const shortReasons = [];
  const short = (m) => { if (SEND) soft(m); console.log("CHECK: " + m); shortReasons.push(m); };
  if (lowMode && fee0 * 2n > reserve0) short(`low-balance mode: the open fee ${fmt(fee0)} FLOP is more than half of the ${fmt(reserve0)} FLOP that stays in the wallet`);
  if (ALL || lowMode) {
    const spendable = free0 > reserve0 ? free0 - reserve0 : 0n;
    if (spendable < needEscrow) short(`not enough free FLOP to spend (need an escrow of at least ${fmt(needEscrow)} above the fee reserve ${fmt(reserve0)})`);
    escrow = spendable;
    console.log(`all-in mode: escrow would be ${fmt(escrow)} FLOP`);
  } else {
    escrow = parseFlop(process.env.MAX_FLOP || "10"); // CEILING: the escrow of each session is set by the miner, never above this
    if (escrow < MIN_ESCROW) soft(`MAX_FLOP is below the minimum escrow ${fmt(MIN_ESCROW)}`);
    if (free0 < MIN_ESCROW + reserve0) short("not enough free FLOP for the smallest escrow and the fee reserve");
  }

  // the whole balance is split into up to SPLIT_SESSIONS parts of at least the minimum escrow each
  const splitN = (ALL || lowMode) ? Math.max(1, Math.min(SPLIT_SESSIONS, Number(escrow / (needEscrow > 0n ? needEscrow : 1n)))) : 1;
  const perPart = escrow / BigInt(splitN);
  if (splitN > 1) console.log(`split: ${splitN} sessions of about ${fmt(perPart)} FLOP each, with different miners`);

  // 3) the burn budget: failed attempts still pay the fee, so stop after losing too much in one job
  let startFree = free0;
  try {
    const st = JSON.parse(readFileSync(STATE_FILE, "utf8"));
    if (st && st.startFree) startFree = BigInt(st.startFree);
  } catch {
    try { writeFileSync(STATE_FILE, JSON.stringify({ startFree: free0.toString() })); } catch {}
  }
  if (startFree > free0 && startFree - free0 > BURN_MAX) {
    soft(`fee burn limit reached in this run (lost ${fmt(startFree - free0)} FLOP, limit ${fmt(BURN_MAX)}); will try again later`);
  }

  let list;
  let outside = false;
  const om = (process.env.MINER || "").trim();
  const oe = safeOrigin((process.env.ENDPOINT || "").trim());
  if (om && oe) {
    if (!/^5[1-9A-HJ-NP-Za-km-z]{46,47}$/.test(om)) stop("MINER is not an SS58 address");
    const p = await proof({ miner: om, endpoint: oe, paid: 0, bad: 0, ratio: 1, ageMin: 0, minEscrow: 0n, score: 0 });
    list = p ? [p] : [];
  } else {
    const found = discover();
    console.log("candidate pairs found in public issues:", found.length);
    const fresh = (c) => c.ageMin <= 30 && c.ratio >= 0.8;
    // a) miners that recently settled payments on the explorer
    const rankAllRaw = (await pool(found, 12, rank)).filter(Boolean);
    const seenEsc = rankAllRaw.map((c) => c.minEscrow).filter((x) => x > 0n);
    if (seenEsc.length) {
      const lowest = seenEsc.reduce((a, b) => (a < b ? a : b));
      const fits = rankAllRaw.filter((c) => c.minEscrow <= perPart).length;
      console.log(`CHECK: smallest escrow of recent settled sessions: ${fmt(lowest)} FLOP; miners at or below the escrow of one part ${fmt(perPart)}: ${fits} of ${rankAllRaw.length}`);
    }
    // when the balance is short (dry run only) do not filter by escrow, so the check still lists the miners
    const rankedAll = rankAllRaw.filter((c) => shortReasons.length > 0 || c.minEscrow <= perPart);
    console.log("miners with recent settled payments on the explorer:", rankedAll.length);
    const ranked = [...rankedAll]
      .sort((a, b) => (Number(fresh(b)) - Number(fresh(a))) || (b.score - a.score))
      .slice(0, Number(process.env.PROOF_POOL || 400)); // the model name is only known after the info-proof, so check many miners to find the big models
    const proven = (await pool(ranked, 16, proof)).filter(Boolean);
    {
      const sz = (c) => { const m = String(c.slug || "").match(/(\d+(?:\.\d+)?)\s*b\b/i); return m ? Number(m[1]) : 0; };
      const bySlug = {};
      for (const c of proven) bySlug[c.slug] = (bySlug[c.slug] || 0) + 1;
      console.log("ready miners by model (checked " + ranked.length + "): " + Object.entries(bySlug).sort((x, y) => sz({ slug: y[0] }) - sz({ slug: x[0] })).map(([k, v]) => `${k} x${v}`).join(", "));
    }
    const good = proven.filter(fresh);
    const rest = proven.filter((c) => !fresh(c));
    // the biggest model first: more compute per token = more G_n = more vouchers (14b beats 8b, 32b beats 14b)
    const sizeOf = (c) => { const m = String(c.slug || "").match(/(\d+(?:\.\d+)?)\s*b\b/i); return m ? Number(m[1]) : 0; };
    // same size: the miner with the better success ratio first. Fresh miners stay ahead of the others, but the others are sorted by size too
    // (the explorer often gives no timestamps, so every miner counts as "not fresh").
    // healthy miners (good success ratio and a real payment history) come first, the biggest model first among them; the rest only after them
    const shaky = (c) => (Number(c.ratio || 0) >= HEALTHY_RATIO && Number(c.paid || 0) >= HEALTHY_MIN_PAID && !(c.recent10Bad > 0) ? 0 : 1); // no timeout or refund among its last 10 finished channels
    // big models (30b and up) come after the smaller healthy ones: in practice they answer much less often (set BIG_LAST=0 to put them first again)
    const bigK = (c) => (String(process.env.BIG_LAST || "1") !== "0" && sizeOf(c) >= BIG_MODEL_B ? 1 : 0);
    const bySize = (x, y) => (shaky(x) - shaky(y)) || (bigK(x) - bigK(y)) || (sizeOf(y) - sizeOf(x)) || (Number(y.ratio || 0) - Number(x.ratio || 0)) || ((y.paid || 0) - (x.paid || 0));
    list = [...good.sort(bySize), ...rest.sort(bySize)];
    const bad0 = loadBad();
    // Miners to avoid by hand: the AVOID_MINERS variable, addresses or their first 6+ characters, separated by commas or spaces.
    const avoid = (process.env.AVOID_MINERS || "").split(/[\s,]+/).filter((x) => x.length >= 6);
    const okMiner = (c) => !bad0[badKey(c)] && !avoid.some((p) => c.miner.startsWith(p));
    if (avoid.length) console.log(`avoiding ${avoid.length} miner(s) listed in AVOID_MINERS`);
    const nBad0 = list.length;
    list = list.filter(okMiner);
    if (nBad0 !== list.length) console.log(`skipping ${nBad0 - list.length} miner(s) remembered as failed (last ${BAD_MS / 3600000} hours) or slow (last ${SLOW_MS / 86400000} days)`);
    // b) only when none of them is ready: look at the other candidates
    if (!list.length) {
      outside = true;
      console.log("no miner with a recent settled payment is ready; looking at other candidates");
      const seen = new Set(rankedAll.map((c) => c.miner + "|" + c.endpoint));
      const others = shuffle(found.filter((c) => !seen.has(c.miner + "|" + c.endpoint))).slice(0, 40);
      const po = (await pool(others, 4, proof)).filter(Boolean);
      list = po.map((c) => ({ ...c, paid: 0, bad: 0, ratio: 0, ageMin: 9999, minEscrow: 0n, score: 0 }))
        .filter(okMiner);
    }
  }
  console.log(outside ? "source: other candidates (no recent settled payment)" : "source: miners with recent settled payments");
  console.log("miners ready with a working info-proof:", list.length);
  for (const c of list.slice(0, 8)) {
    console.log(`candidate ${c.miner.slice(0, 8)}... ${new URL(c.endpoint).hostname} model=${c.slug} paid6h=${c.paid} ok=${Number(c.ratio).toFixed(2)} lastPaid=${Math.round(c.ageMin)}m seen=${c.seen ?? "?"} span=${c.spanH ?? "?"}h bad=${c.bad ?? 0}`);
  }
  if (!list.length) soft("no verified miner found right now; try again later");

  if (!SEND) {
    console.log("DRY RUN: nothing was paid.");
    const why = [];
    if (!feeOk) why.push(`fee ${fmt(fee0)} FLOP is above the limit ${fmt(MAX_FEE)} FLOP`);
    if (shortReasons.length) why.push("balance too low: " + shortReasons.join("; "));
    console.log(why.length ? `CHECK RESULT: CANNOT SPEND now (${why.join(" | ")})` : "CHECK RESULT: CAN SPEND now (fee within limit, balance enough, miner ready)");
    await api.disconnect();
    process.exit(0);
  }

  // ---- the split run: parts with different miners, left channels refunded at the end of each round ----
  const paid = [];      // { c, esc, m }
  let stuck = [];       // { cid, c, esc, verified, verifiedSecs }: channels left without an answer
  const unresolved = []; // left channels that could not be refunded
  { const f = []; await drainPending(pair, f); for (const cid of f) unresolved.push({ cid }); } // channels kept by earlier passes
  // Multi-turn mode: only rank the miners (checks, balance and refunds above are done); multi.mjs walks the list and opens the session.
  if (process.env.CANDIDATES_ONLY === "1") {
    const out = list.slice(0, 30).map((c) => ({ miner: c.miner, endpoint: c.endpoint, model: c.slug, ratio: Number(c.ratio || 0), paid: c.paid || 0, recent10Bad: c.recent10Bad || 0 }));
    writeFileSync(".candidates.json", JSON.stringify(out));
    if (unresolved.length) console.log(`UNRESOLVED CHANNELS: ${[...new Set(unresolved.map((x) => x.cid))].join(" ")}`);
    console.log(`CANDIDATES OK ${out.length}`);
    await api.disconnect();
    process.exit(0);
  }
  let committed = 0n;   // escrow that is out of the wallet (paid or locked in a channel)
  let minerIdx = 0;
  let attempts = 0;
  let parts = splitN;
  const MAX_ATTEMPTS = Number(process.env.MAX_ATTEMPTS || 2);
  const defer = PATIENCE_MS > 0;
  // end the attempts of the round; exits at once only when nothing is out of the wallet
  const mustEnd = (msg) => {
    if (paid.length === 0 && stuck.length === 0 && unresolved.length === 0) soft(msg);
    console.log("SOFT STOP: " + msg + " (this round ends here)");
    return true;
  };

  for (let round = 1; round <= SPLIT_ROUNDS && parts > 0; round++) {
    console.log(`=== round ${round}: up to ${parts} session(s) with different miners`);
    let partsLeft = parts;
    let needFresh = false;
    const fullMiners = new Set();
    while (partsLeft > 0) {
      if (attempts >= MAX_ATTEMPTS) { console.log("attempt limit reached"); break; }
      if (Date.now() - T0 > BUDGET_MS) { console.log("time budget used; not starting another miner"); break; }
      if (minerIdx >= list.length) { console.log("no more miners to try"); break; }
      const c = list[minerIdx++];
      // a fresh connection for every miner: the public RPC sometimes drops long-lived sockets
      if (!api || !api.isConnected || needFresh) { api = await freshApi(api); needFresh = false; } // only after a session (or a dropped socket) a new connection; candidates that are just skipped share one
      if (!api) { console.log("no websocket right now; trying the next miner later"); await sleep(10000); continue; }
      const spec = api.runtimeVersion.specVersion.toNumber();
      const supported = sdk.SUPPORTED_SPEC_VERSIONS;
      if (supported && ![...supported].map(Number).includes(spec)) stop(`SDK does not support runtime ${spec}`);

      // the fee changes within minutes: read it again right before opening
      const fee = await openFee(api, pair);
      REC_FEE = await refundFee(api, pair);
      if (fee === null) { if (mustEnd("cannot read the network open fee, so nothing more is paid")) break; }
      if (fee > MAX_FEE) { if (mustEnd(`network open fee ${fmt(fee)} FLOP rose above the limit ${fmt(MAX_FEE)} FLOP`)) break; }

      // a miner needs free FLOP of its own to pay evidence fees, and those follow the same multiplier
      const minerNeed = fee * 4n > 3n * FLOP ? fee * 4n : 3n * FLOP;
      let mfree = null;
      try { mfree = await freeOf(api, c.miner); } catch {}
      if (mfree !== null && mfree < minerNeed) {
        console.log(`skipping ${c.miner.slice(0, 8)}...: miner fee balance ${fmt(mfree)} FLOP is below ${fmt(minerNeed)}`);
        continue;
      }
      if (fullMiners.has(c.miner)) continue; // same miner address on another endpoint: already known to be full in this pass
      if (!(await capacityOk(api, c.miner))) { fullMiners.add(c.miner); continue; }

      const free = await freeOf(api, pair.address);
      const lost = startFree > free + committed ? startFree - free - committed : 0n;
      if (lost > BURN_MAX) {
        if (mustEnd(`fee burn limit reached in this run (lost ${fmt(lost)} FLOP, limit ${fmt(BURN_MAX)})`)) break;
      }
      // gas: this fee and the fees of the parts still to open, plus the refund calls of the channels that may be left
      const recFee = REC_FEE > fee ? REC_FEE : fee;
      const reserve = reserveFor(fee) + BigInt(Math.max(partsLeft - 1, 0)) * fee + BigInt(Math.max(splitN - 1, 0)) * recFee;
      if (!(ALL || lowMode) && free < MIN_ESCROW + reserve) {
        if (mustEnd(`not enough free FLOP for even the smallest escrow ${fmt(MIN_ESCROW)} FLOP above the fee reserve ${fmt(reserve)} FLOP (wallet ${fmt(free)} FLOP)`)) break;
      }
      let esc = escrow;
      if (!(ALL || lowMode)) {
        // the escrow follows the miner: the smallest escrow of its recent paid sessions (what it has accepted), never above the ceiling
        const asked = c.minEscrow > 0n ? c.minEscrow : MIN_ESCROW;
        esc = asked > MIN_ESCROW ? asked : MIN_ESCROW;
        if (esc > escrow) { console.log(`skipping ${c.miner.slice(0, 8)}...: it asks for ${fmt(esc)} FLOP, above the ceiling ${fmt(escrow)} FLOP`); continue; }
        if (free < esc + reserve) { console.log(`skipping ${c.miner.slice(0, 8)}...: it asks for ${fmt(esc)} FLOP and the wallet has ${fmt(free)} FLOP (fee reserve ${fmt(reserve)})`); continue; }
      }
      if (ALL || lowMode) {
        const spendable = free > reserve ? free - reserve : 0n;
        esc = spendable / BigInt(partsLeft);
        if (esc < needEscrow) {
          const maxParts = needEscrow > 0n ? Number(spendable / needEscrow) : 0;
          if (maxParts >= 1) { partsLeft = Math.min(partsLeft, maxParts); esc = spendable / BigInt(partsLeft); }
          else { if (mustEnd(`not enough free FLOP left to open another session (need an escrow of at least ${fmt(needEscrow)} above ${fmt(reserve)} of gas reserve)`)) break; }
        }
      } else if (free < esc + reserve) {
        if (mustEnd("not enough free FLOP for the escrow and the fee reserve")) break;
      }

      // re-check that the miner still answers and is ready, right before paying
      const again = await liveCheck(c);
      if (!again) { console.log(`skipping ${c.miner.slice(0, 8)}...: not connected or not ready (live check failed just now)`); continue; }
      c.slug = again.slug;
      let offerDur = 0;
      let useVia = OFFER_OFF ? "force" : OPEN_VIA;
      let off = null;
      if (useVia === "offer") {
        // the escrow is the one the miner's own offer asks (never more: in offer mode the whole escrow is what the miner can take)
        const fo = await fetchOffer(c);
        if (!fo.offer && fo.unparsable) { console.log(`${c.miner.slice(0, 8)}...: its offer answer cannot be read (${fo.reason}); this session is opened with force instead`); useVia = "force"; }
        else if (!fo.offer) { console.log(`skipping ${c.miner.slice(0, 8)}...: no signed offer right now (${fo.reason})`); continue; }
        else off = fo.offer;
      }
      if (useVia === "offer") {
        if (off.minEscrow > escrow) { console.log(`skipping ${c.miner.slice(0, 8)}...: its offer asks for ${fmt(off.minEscrow)} FLOP, above the ceiling ${fmt(escrow)} FLOP`); continue; }
        if (free < off.minEscrow + reserve) { console.log(`skipping ${c.miner.slice(0, 8)}...: its offer asks for ${fmt(off.minEscrow)} FLOP and the wallet has ${fmt(free)} FLOP (fee reserve ${fmt(reserve)})`); continue; }
        esc = off.minEscrow;
        offerDur = off.maxDuration;
      }

      attempts++;
      console.log(`session ${attempts}: ${c.miner.slice(0, 8)}... at ${new URL(c.endpoint).hostname} (model ${c.slug}); open fee ${fmt(fee)} FLOP; escrow ${fmt(esc)} FLOP; via ${useVia}; max tokens ${maxTokensFor(c.slug)}; ${partsLeft} part(s) left`);
      const multNow = await multOf(api);
      if (multNow !== null) console.log(`fee multiplier now: ${multNow.toFixed(1)}x (ceiling ${MAX_MULT}x)`);
      const drops0 = wsDrops;
      let m = null;
      for (const ix of (useVia === "offer" ? INDEXERS : [null])) {
        m = await runOne(api, pair, c, esc, `s${attempts}`, {
          patienceMs: PATIENCE_MS > 0 && modelSize(c.slug) >= BIG_MODEL_B ? Math.max(PATIENCE_MS, PATIENCE_BIG_MS) : PATIENCE_MS,
          settleMs: SETTLE_MS, defer, via: useVia, indexerUrl: ix,
          maxDurationSec: offerDur ? Math.min(MAX_DURATION_SEC, offerDur) : MAX_DURATION_SEC,
        });
        if (!m.noCost || m.needForce) break;
        console.log(`no usable offer through ${ix} (nothing was paid)`);
      }
      needFresh = true; // a session used this connection
      if (m.needForce) {
        OFFER_OFF = true;
        try { writeFileSync(".offer-off", "1"); } catch {}
        attempts--;
        console.log("the SDK refuses offer mode with this agent's options (" + String(m.msg).slice(0, 80) + "); nothing was paid, every session of this job now opens with force");
        continue;
      }
      if (m.noCost) { attempts--; console.log(`no usable offer for ${c.miner.slice(0, 8)}... on any indexer; nothing was paid, next miner`); continue; }

      const rpcDrop = wsDrops > drops0; // the websocket to the chain closed during this session
      if (rpcDrop && RPC_LIST.length > 1) { rpcIdx++; console.log(`the RPC websocket dropped: the next connections use ${rpcNow()}`); }
      const stormy = multNow !== null && multNow > 50; // many miners sign no offers above 50x, so a missing acknowledgement may not be their fault
      if (m.ok) {
        try { if (m.result && m.result.channelId) dropPending(m.result.channelId); } catch {} // settled: nothing to refund
        if (m.verifiedSecs != null && m.verifiedSecs > SLOW_SECS) {
          markBad(c, "slow", m.verifiedSecs);
          console.log(`this miner needed ${m.verifiedSecs}s for the reply (more than ${SLOW_SECS}s): remembered as slow for ${SLOW_MS / 86400000} days`);
        }
        paid.push({ c, esc, m });
        committed += esc;
        partsLeft--;
        console.log(`session ${attempts} settled; ${paid.length} paid so far`);
        continue;
      }
      if (m.deferred) {
        const bigM = modelSize(c.slug) >= BIG_MODEL_B;
        if (rpcDrop) {
          console.log(`the RPC websocket dropped during this session: not remembering ${c.miner.slice(0, 8)}... as failed`);
        } else {
          markBad(c, (stormy || bigM) ? "fail" : "slow", m.verifiedSecs);
          console.log(`remembering ${c.miner.slice(0, 8)}... as ${(stormy || bigM) ? "failed (a few hours)" : "slow"} (no answer in time)`);
          tableScale = Math.max(TABLE_SCALE_MIN, tableScale * 0.75); // default 1: the prompt is never made smaller (a short prompt = few G_n)
        }
        stuck.push({ cid: m.cid, c, esc, verified: !!m.verified, verifiedSecs: m.verifiedSecs });
        committed += esc;
        // the part is NOT done: the next miner takes it at once (up to MAX_ATTEMPTS miners); all left channels are refunded at the end
        try { await api.disconnect(); } catch {} // cuts the abandoned session
        api = null;
        continue;
      }
      // a failure that left the FLOP in the wallet: the next miner takes the same part
      if (m.noBlame || rpcDrop) {
        console.log("not remembering this miner as failed" + (rpcDrop ? " (the RPC websocket dropped)" : ""));
      } else {
        const slow = !stormy && ((m.verifiedSecs != null && m.verifiedSecs > SLOW_SECS) || /acknowledg/i.test(String(m.msg || "")));
        markBad(c, slow ? "slow" : "fail", m.verifiedSecs);
        console.log(slow
          ? `remembering ${c.miner.slice(0, 8)}... as slow (no acknowledgement or too late) for ${SLOW_MS / 86400000} days`
          : `remembering ${c.miner.slice(0, 8)}... as failed for ${BAD_MS / 3600000} hours`);
      }
      await sleep(3000);
    }

    // ---- end of the round: refund the left channels, and spend what comes back in the next round ----
    let back = 0;
    if (stuck.length) {
      console.log(`=== refund: ${stuck.length} channel(s) left without an answer`);
      for (const sc of stuck) {
        const st = await channelName(sc.cid);
        const closed = st === "none" || (st && /Closed|Settled/i.test(st));
        const ro = { maxWaitS: NOWAIT ? 20 : REFUND_MAX_WAIT_S };
        const r = closed ? "gone" : await selfRecover(pair, sc.cid, ro);
        if (r !== "pending" || !NOWAIT) dropPending(sc.cid); // resolved here, or handed to recover below
        if (r === "pending" && NOWAIT) { addPending(sc.cid, sc.verified, ro.waitS); console.log(`channel ${sc.cid} cannot be refunded yet; kept for the next pass (no waiting)`); continue; }
        if (r === "failed" || r === "pending") { unresolved.push(sc); console.log(r === "pending" ? `channel ${sc.cid} cannot be refunded yet; left for the recover workflow` : `channel ${sc.cid} could not be refunded`); continue; }
        if (r === "gone" && sc.verified) {
          paid.push({ c: sc.c, esc: sc.esc, m: { verifiedSecs: sc.verifiedSecs, result: { channelId: sc.cid, settleTx: "(settled after waiting)", reply: "(reply verified earlier)" } } });
          console.log(`channel ${sc.cid} is closed after a verified reply: it counts as paid`);
        } else {
          committed -= sc.esc;
          back++;
          console.log(`channel ${sc.cid}: ${r}; its escrow is back in the wallet`);
        }
      }
      stuck = [];
    }
    parts = Math.min(partsLeft, back); // parts still missing after this round, and FLOP that came back to pay them
    if (parts > 0 && Date.now() - T0 > BUDGET_MS) { console.log("time budget used; the refunded FLOP stays for the next run"); break; }
  }

  try { if (api) await api.disconnect(); } catch {}
  let total = 0n;
  for (const p of paid) {
    total += p.esc;
    console.log("SPEND OK");
    console.log("miner:", p.c.miner);
    console.log("spent FLOP:", fmt(p.esc));
    console.log("channel:", idHex(p.m.result.channelId));
    // what the SDK reports about this session (G_n, tokens, price ... whatever it holds), to compare sessions with each other
    try {
      const r = p.m.result || {};
      for (const [k, v] of Object.entries(r)) {
        if (/reply|channelId|settleTx/i.test(k)) continue;
        const txt = JSON.stringify(v, (kk, vv) => (typeof vv === "bigint" ? vv.toString() : vv));
        if (txt && txt.length <= 240) console.log(`result.${k}: ${txt}`);
        else if (txt) console.log(`result.${k}: (${txt.length} characters)`);
      }
    } catch {}
    console.log("settleTx:", String((p.m.result && p.m.result.settleTx) || ""));
    console.log("reply:", String((p.m.result && p.m.result.reply) || "").slice(0, 120).replace(/\s+/g, " "));
  }
  if (paid.length) console.log(`spent FLOP in this run: ${fmt(total)} in ${paid.length} session(s)`);
  if (unresolved.length || (!NOWAIT && loadPending().length)) {
    // the refund inside this run did not finish (any reason): close here, the workflow hands each channel to the recover workflow
    const ids = [...new Set([...unresolved.map((x) => x.cid), ...(NOWAIT ? [] : loadPending().map((x) => x.cid))])];
    if (!NOWAIT) savePending([]);
    console.log(`UNRESOLVED CHANNELS: ${ids.join(" ")}`);
    console.log("closing this run; the recover workflow takes these channels and the next spend run starts");
  }
  if (paid.length) process.exit(0);
  soft("no miner completed a paid session in this run; will try again");
}

main().catch((e) => stop(String(e && e.message ? e.message : e).slice(0, 300)));
