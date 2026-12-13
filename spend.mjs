// FLOP Testnet agent: pay one independent miner for an inference session.
// MAX_FLOP=all spends the whole free balance minus a fee-scaled reserve in one session.
// v5 (after the Dec 4 runtime upgrade made channel opens expensive and variable):
//  - reads the network fee of opening a channel before every paid session and skips when it is
//    above MAX_OPEN_FEE (default 1.3 FLOP), because a failed open still pays the full fee
//  - keeps a reserve of 1.5 x that fee (+0.2 FLOP) for the open and for refund calls
//  - never opens below the 3.5 FLOP minimum escrow
//  - stops a run once more than BURN_MAX (default 3 FLOP) was lost to failed attempts
//  - each run looks for up to three miners that recently settled payments on the explorer and only
//    when none is ready it looks at other candidates
//  - remembers miners whose paid session failed and skips them for BAD_HOURS (default 6) hours
//  - re-checks the miner's info-proof right before opening the channel
//  - a dry run also prints the smallest escrow that miners recently settled
//  - low-balance mode: when the balance cannot pay the normal 3.5 escrow, it spends everything except exactly 0.2 FLOP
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
const EXPLORER = "https://testnet.flopscan.io/api/miners/";
const STATE_FILE = ".spend-state.json";
const SEND = process.env.SEND === "true";
const ALL = (process.env.MAX_FLOP || "").trim().toLowerCase() === "all";
const SS58 = /\b5[1-9A-HJ-NP-Za-km-z]{46,47}\b/g;
const SKIP_HOSTS = /(^|\.)(github\.com|githubusercontent\.com|flop\.network|flop\.finance|flopscan\.io|polkadot\.js\.org|x\.com|twitter\.com|discord\.com|t\.me)$/;
const FLOP = 1_000_000_000_000_000_000n;
const EXTRA_RESERVE = 200_000_000_000_000_000n; // 0.2 FLOP on top of 3 x the open fee
const SESSION_TIMEOUT_MS = 28 * 60 * 1000; // give up on one paid session after 28 minutes
const MAX_TRIES = 3; // miners tried in one session (one run of this script)
const BUDGET_MS = Number(process.env.BUDGET_MIN || 60) * 60 * 1000; // do not start a new miner after this long
const T0 = Date.now();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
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
  "Explain in one sentence what a hash function does.",
  "Give me one tip for learning a new language faster.",
  "What is the difference between a process and a thread, in one sentence?",
  "Suggest a name for a small coffee shop that sells books.",
  "Why is the sky blue? Answer in one sentence.",
  "Describe how a binary search works in one sentence.",
  "Give one reason to drink more water during the day.",
  "What does an API do, in simple words?",
  "Write one short line about the sea at night.",
  "What is a good first step when debugging a program?",
  "Explain what an escrow is in one sentence.",
  "Name one healthy snack that is quick to prepare.",
  "What is the capital of Australia, and one fact about it?",
  "Explain recursion to a beginner in one sentence.",
  "Give one tip for a calm morning routine.",
  "What is inflation, in one short sentence?",
  "Suggest a title for a story about a lost umbrella.",
  "How do plants make food from sunlight, in one sentence?",
  "What is the main idea of supply and demand?",
  "Give one tip to keep a laptop battery healthy.",
  "Explain what a database index is in one sentence.",
  "Why do cats purr? Answer briefly.",
  "Suggest one weekend activity that costs nothing.",
  "What is the difference between weather and climate?",
  "Give a short reminder to stretch while working.",
  "Describe what a blockchain is in one sentence.",
  "What makes a password strong? Answer in one sentence.",
  "Suggest one way to save a little money each week.",
  "Explain what machine learning is to a ten year old.",
  "What is a good question to ask at the end of an interview?",
];
const pickPrompt = () => {
  const custom = (process.env.PROMPT || "").trim();
  if (custom) return custom.slice(0, 300);
  return PROMPTS[Math.floor(Math.random() * PROMPTS.length)];
};

// Miners that failed or were slow are remembered between runs (the workflow restores and saves this file).
//  - kind "fail": a failed session, skipped for BAD_HOURS (default 6) hours
//  - kind "slow": no acknowledgement, or a reply slower than SLOW_SECONDS (default 180) seconds, skipped for SLOW_DAYS (default 3) days
const BAD_FILE = ".bad-miners.json";
const BAD_MS = Number(process.env.BAD_HOURS || 6) * 3600 * 1000;
const SLOW_MS = Number(process.env.SLOW_DAYS || 3) * 86400 * 1000;
const SLOW_SECS = Number(process.env.SLOW_SECONDS || 180);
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
const MIN_ESCROW = parseFlop((process.env.MIN_ESCROW || "3.5").trim()); // the miners' minimum escrow
const BURN_MAX = parseFlop((process.env.BURN_MAX || "3").trim()); // most FLOP a run may lose to failed attempts
const REFUND_FEE_MIN = MAX_FEE + MAX_FEE / 4n; // free FLOP needed for one refund call
const reserveFor = (fee) => ((fee === null ? MAX_FEE : fee) * 3n) / 2n + EXTRA_RESERVE; // 1.5 x the open fee + 0.2 FLOP
// Low-balance mode: when the balance is too small for the normal escrow, spend everything except exactly 0.2 FLOP
// By default it starts as soon as the free balance cannot pay the normal escrow plus the fee reserve;
// set LOW_BALANCE_BELOW (for example 1) to use a fixed limit instead.
const LOW_BELOW = process.env.LOW_BALANCE_BELOW ? parseFlop(process.env.LOW_BALANCE_BELOW.trim()) : null;
const LOW_RESERVE = parseFlop("0.2");
const LOW_MIN = parseFlop((process.env.LOW_MIN_ESCROW || "0.8").trim()); // smallest escrow worth opening in this mode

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
async function selfRecover(pair, channelHex) {
  const id = "0x" + String(channelHex).replace(/^0x/, "");
  for (let k = 0; k < 6; k++) {
    let a = null;
    try {
      a = await connect();
      const head = await a.rpc.chain.getFinalizedHead();
      const header = await a.rpc.chain.getHeader(head);
      const finalized = header.number.toNumber();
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
      if (deadline && finalized <= deadline) {
        const waitS = Math.min(Math.ceil((deadline - finalized) * 1.1) + 20, 1500);
        console.log(`channel is ${name}: waiting ${waitS}s for block ${deadline} before calling ${call}`);
        await a.disconnect();
        await sleep(waitS * 1000);
        continue;
      }
      if (!a.tx.computeChannel || !a.tx.computeChannel[call]) { await a.disconnect(); return "failed"; }
      const free = await freeOf(a, pair.address);
      if (free < REFUND_FEE_MIN) {
        console.log(`not enough free FLOP for the refund fee (have ${fmt(free)}, need about ${fmt(REFUND_FEE_MIN)})`);
        await a.disconnect();
        return "failed";
      }
      await Promise.race([
        new Promise((resolve, reject) => {
          a.tx.computeChannel[call](id).signAndSend(pair, ({ status, dispatchError }) => {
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
  return { ...c, paid: paidS.length, bad, ratio, ageMin, minEscrow, seen, spanH, score: paidS.length * ratio };
}

async function proof(c) {
  const challenge = randomBytes(32).toString("hex");
  const r = await http(c.endpoint + "/session/info-proof", { challenge }, 10000, 16384);
  const p = r.json?.proof || r.json;
  const slug = p?.model_identity?.requested_slug;
  if (r.status !== 200 || typeof slug !== "string" || !slug) return null;
  const ready = r.json?.ready ?? p?.ready;
  if (ready === false) return null; // the miner says it is not ready
  return { ...c, slug };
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
async function runOne(api, pair, c, esc, label) {
  let preparedId = null;
  let verified = false;
  let verifiedSecs = null;
  const t0 = Date.now();
  const el = () => `[+${Math.round((Date.now() - t0) / 1000)}s]`; // time since this session started, to see where the minutes go
  const timer = { id: null };
  try {
    const userText = pickPrompt();
    console.log(`${label} question: ${userText}`);
    const chat = {
      version: "flop.chat-turn.v2",
      model: c.slug,
      messages: [
        { role: "system", content: "/no_think\nAnswer in one short sentence." },
        { role: "user", content: userText + " /no_think" },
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
        onPrepared: async (intent) => {
          preparedId = idHex(intent.channelId);
          console.log(`${label} channel prepared ${el()}:`, preparedId);
        },
        onVerified: async () => { verified = true; verifiedSecs = Math.round((Date.now() - t0) / 1000); console.log(`${label} reply verified ${el()}`); },
      }),
      new Promise((_, rej) => { timer.id = setTimeout(() => rej(new Error("session timeout")), SESSION_TIMEOUT_MS); }),
    ]);
    clearTimeout(timer.id);
    return { ok: true, result, verifiedSecs };
  } catch (e) {
    clearTimeout(timer.id);
    const msg = String(e?.message || e).slice(0, 300);
    console.log(`${label} session failed ${el()}:`, msg);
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
    if (msg === "session timeout") stop(`open outcome unknown; session timed out${preparedId ? " (channel " + preparedId + ")" : " before a channel was prepared"}; not retrying. Check the explorer before running again.`);
    if (/outcome unknown/i.test(msg)) {
      // The connection may simply have dropped. Read the channel on a fresh connection instead of giving up.
      const m = String(e?.message || e).match(/0x[0-9a-fA-F]{64}/);
      const cid = m ? m[0] : preparedId ? "0x" + preparedId.replace(/^0x/, "") : null;
      if (!cid) stop("open outcome unknown; no channel id was captured; not retrying. Look for the channel id in the log above.");
      console.log(`outcome unknown; checking channel ${cid} on a fresh connection (up to about 3 minutes)...`);
      let state = null;
      for (let k = 0; k < 9; k++) {
        await sleep(20000);
        state = await channelName(cid);
        console.log(`channel state check ${k + 1}/9:`, state === null ? "unreadable" : state);
        if (state === "none" || (state && /Closed|Settled/i.test(state))) break;
      }
      let r;
      if (state === "none" || (state && /Closed|Settled/i.test(state))) r = "gone";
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
  if (fee0 === null) soft("cannot read the network open fee, so nothing is paid (the fee limit cannot be checked)");
  const feeOk = fee0 <= MAX_FEE;
  if (!feeOk) {
    if (SEND) soft(`network open fee ${fmt(fee0)} FLOP is above the limit ${fmt(MAX_FEE)} FLOP; skipping`);
    console.log("CHECK: the fee is above the limit, so a real run would skip now (the check continues)");
  }

  // 2) the balance rule: escrow of at least the miners' minimum plus a fee-scaled reserve
  const free0 = await freeOf(api, pair.address);
  const lowMode = isLow(free0, fee0);
  const needEscrow = lowMode ? LOW_MIN : normalNeed;
  const reserve0 = lowMode ? LOW_RESERVE : reserveFor(fee0);
  if (lowMode) console.log(`LOW-BALANCE MODE: free FLOP is too small for the normal escrow; everything except ${fmt(LOW_RESERVE)} FLOP goes into escrow`);
  console.log(`free FLOP: ${fmt(free0)} (reserve for fees: ${fmt(reserve0)})`);
  const needTotal = needEscrow + reserve0;
  console.log(`CHECK: free ${fmt(free0)} FLOP; a session needs at least ${fmt(needTotal)} FLOP (escrow ${fmt(needEscrow)} + fee reserve ${fmt(reserve0)}); ${free0 >= needTotal ? "balance is enough" : "short by " + fmt(needTotal - free0) + " FLOP"}`);
  let escrow;
  const shortReasons = [];
  const short = (m) => { if (SEND) soft(m); console.log("CHECK: " + m); shortReasons.push(m); };
  if (lowMode && fee0 > LOW_RESERVE) short(`low-balance mode: the open fee ${fmt(fee0)} FLOP is above the ${fmt(LOW_RESERVE)} FLOP that stays in the wallet`);
  if (ALL || lowMode) {
    const spendable = free0 > reserve0 ? free0 - reserve0 : 0n;
    if (spendable < needEscrow) short(`not enough free FLOP to spend (need an escrow of at least ${fmt(needEscrow)} above the fee reserve ${fmt(reserve0)})`);
    escrow = spendable;
    console.log(`all-in mode: escrow would be ${fmt(escrow)} FLOP`);
  } else {
    escrow = parseFlop(process.env.MAX_FLOP || "3.5");
    if (escrow < MIN_ESCROW) soft(`MAX_FLOP is below the minimum escrow ${fmt(MIN_ESCROW)}`);
    if (free0 < escrow + reserve0) short("not enough free FLOP for the escrow and the fee reserve");
  }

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
    const rankAllRaw = (await pool(found, 6, rank)).filter(Boolean);
    const seenEsc = rankAllRaw.map((c) => c.minEscrow).filter((x) => x > 0n);
    if (seenEsc.length) {
      const lowest = seenEsc.reduce((a, b) => (a < b ? a : b));
      const fits = rankAllRaw.filter((c) => c.minEscrow <= escrow).length;
      console.log(`CHECK: smallest escrow of recent settled sessions: ${fmt(lowest)} FLOP; miners at or below your escrow ${fmt(escrow)}: ${fits} of ${rankAllRaw.length}`);
    }
    // when the balance is short (dry run only) do not filter by escrow, so the check still lists the miners
    const rankedAll = rankAllRaw.filter((c) => shortReasons.length > 0 || c.minEscrow <= escrow);
    console.log("miners with recent settled payments on the explorer:", rankedAll.length);
    const ranked = [...rankedAll]
      .sort((a, b) => (Number(fresh(b)) - Number(fresh(a))) || (b.score - a.score))
      .slice(0, 30);
    const proven = (await pool(ranked, 4, proof)).filter(Boolean);
    const good = proven.filter(fresh);
    const rest = proven.filter((c) => !fresh(c));
    list = [...shuffle(good.slice(0, 12)), ...good.slice(12), ...rest];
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

  let tries = 0;
  for (const c of list.slice(0, 14)) {
    if (tries >= MAX_TRIES) break;
    if (Date.now() - T0 > BUDGET_MS) { console.log("time budget used; not starting another miner"); break; }
    // a fresh connection for every miner: the public RPC sometimes drops long-lived sockets
    api = await freshApi(api);
    if (!api) { console.log("no websocket right now; trying the next miner later"); await sleep(10000); continue; }
    const spec = api.runtimeVersion.specVersion.toNumber();
    const supported = sdk.SUPPORTED_SPEC_VERSIONS;
    if (supported && ![...supported].map(Number).includes(spec)) stop(`SDK does not support runtime ${spec}`);

    // the fee changes within minutes: read it again right before opening
    const fee = await openFee(api, pair);
    if (fee === null) soft("cannot read the network open fee, so nothing is paid");
    if (fee > MAX_FEE) soft(`network open fee ${fmt(fee)} FLOP rose above the limit ${fmt(MAX_FEE)} FLOP; skipping`);

    // a miner needs free FLOP of its own to pay evidence fees, and those follow the same multiplier
    const minerNeed = fee * 4n > 3n * FLOP ? fee * 4n : 3n * FLOP;
    let mfree = null;
    try { mfree = await freeOf(api, c.miner); } catch {}
    if (mfree !== null && mfree < minerNeed) {
      console.log(`skipping ${c.miner.slice(0, 8)}...: miner fee balance ${fmt(mfree)} FLOP is below ${fmt(minerNeed)}`);
      continue;
    }
    if (!(await capacityOk(api, c.miner))) continue;

    const free = await freeOf(api, pair.address);
    if (startFree > free && startFree - free > BURN_MAX) {
      soft(`fee burn limit reached in this run (lost ${fmt(startFree - free)} FLOP, limit ${fmt(BURN_MAX)}); will try again later`);
    }
    const lowNow = isLow(free, fee);
    const needNow = lowNow ? LOW_MIN : normalNeed;
    if (lowNow && fee > LOW_RESERVE) soft(`low-balance mode: the open fee ${fmt(fee)} FLOP is above the ${fmt(LOW_RESERVE)} FLOP that stays in the wallet; skipping`);
    const reserve = lowNow ? LOW_RESERVE : reserveFor(fee);
    let esc = escrow;
    if (ALL || lowNow) {
      esc = free > reserve ? free - reserve : 0n;
      if (esc < needNow) soft(`not enough free FLOP left to try another miner (need an escrow of at least ${fmt(needNow)} above ${fmt(reserve)} of fee reserve)`);
    } else if (free < esc + reserve) {
      soft("not enough free FLOP for the escrow and the fee reserve");
    }

    // re-check that the miner still answers and is ready, right before paying
    const again = await proof(c);
    if (!again) { console.log(`skipping ${c.miner.slice(0, 8)}...: not ready any more (info-proof failed just now)`); continue; }
    c.slug = again.slug;

    tries++;
    console.log(`miner ${tries} of ${MAX_TRIES}: ${c.miner.slice(0, 8)}... at ${new URL(c.endpoint).hostname} (model ${c.slug}); open fee ${fmt(fee)} FLOP; escrow ${fmt(esc)} FLOP`);
    const m = await runOne(api, pair, c, esc, "main");
    if (m.ok) {
      if (m.verifiedSecs != null && m.verifiedSecs > SLOW_SECS) {
        markBad(c, "slow", m.verifiedSecs);
        console.log(`this miner needed ${m.verifiedSecs}s for the reply (more than ${SLOW_SECS}s): remembered as slow for ${SLOW_MS / 86400000} days`);
      }
      console.log("SPEND OK");
      console.log("miner:", c.miner);
      console.log("spent FLOP:", fmt(esc));
      console.log("channel:", idHex(m.result.channelId));
      console.log("settleTx:", String(m.result.settleTx || ""));
      console.log("reply:", String(m.result.reply || "").slice(0, 120).replace(/\s+/g, " "));
      try { await api.disconnect(); } catch {}
      process.exit(0);
    }
    if (m.noBlame) {
      console.log("not remembering this miner as failed");
    } else {
      const slow = (m.verifiedSecs != null && m.verifiedSecs > SLOW_SECS) || /acknowledg/i.test(String(m.msg || ""));
      markBad(c, slow ? "slow" : "fail", m.verifiedSecs);
      console.log(slow
        ? `remembering ${c.miner.slice(0, 8)}... as slow (no acknowledgement or too late) for ${SLOW_MS / 86400000} days`
        : `remembering ${c.miner.slice(0, 8)}... as failed for ${BAD_MS / 3600000} hours`);
    }
    await sleep(5000);
  }
  soft("no miner completed a paid session in this run; will try again");
}

main().catch((e) => stop(String(e && e.message ? e.message : e).slice(0, 300)));
