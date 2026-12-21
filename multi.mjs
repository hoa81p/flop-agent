// FLOP Testnet: multi-turn session (one channel, several turns, growing context) with the SDK's LongSession.
//
// Why: after runtime 1014057 the voucher is aggregateGn x 2e-8, and G_n grows with the context. One long turn often meets a
// silent miner; several moderate turns in ONE channel are the shape that minted the most.
//
// Two ways to use it:
//   - AUTO (nothing to type): spend.mjs ranks the miners (CANDIDATES_ONLY=1 writes .candidates.json), this script walks that list,
//     skips every miner that cannot take the session (costs nothing), and runs the session on the first one that can.
//   - MANUAL: ENDPOINT (and MODEL) set, one given miner.
// It spends only when SEND=true. A dry run verifies the miner, quotes the first purchase and exits.
//
// Environment: AGENT_WALLET_SEED, SEND, and optionally
//   ENDPOINT / MODEL / MINER      manual target (the miner address is read from the miner itself when empty)
//   MULTI_TURNS (11)              turns in the one channel
//   MULTI_MAX_ESCROW_FLOP (3)     most one channel may lock; a miner whose own minimum is higher is skipped (auto) or the ceiling is raised (manual)
//   MULTI_MAX_TOKENS (1024)       completion tokens per turn        TABLE_CHARS_MT (8000)   size of the table in turn 1
//   MULTI_HUNT_SEC (420)          how long to keep going round the miners waiting for a free slot   RESERVE_FLOP (3)   FLOP kept free for refund fees
//   RECONNECT_SEC (300)           a turn that cannot get through is retried (backoff, miner ping, chain check) for this long; then the session is dropped
//   HEARTBEAT_SEC (15)            every this many seconds the chain head and the miner are pinged while the session lives
//   CONFIRM_OFFER (0)             1 = also ask the miner for a second signed offer right before the first purchase (can use up a slot)
//   TURN_TARGET_SEC (100)         after each turn the completion tokens are capped so the next turn should take about this long (0 = off)
// Output lines: "SPEND OK ..." / "SOFT STOP: ..." / "MULTI STOP: ..." and "CHANNEL: 0x..." for every channel seen.
import { ApiPromise, WsProvider } from "@polkadot/api";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate, encodeAddress } from "@polkadot/util-crypto";
import { hexToU8a, u8aToHex } from "@polkadot/util";
import * as sdk from "@flop-labs/sdk";
import { mkdirSync, readFileSync, writeFileSync, readdirSync, statSync, chmodSync, existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

const env = process.env;
const num = (v, d) => { const n = Number(v); return Number.isFinite(n) && n > 0 ? n : d; };
const int = (v, d) => Math.floor(num(v, d));
const SEND = env.SEND === "true";
const ENDPOINT = (env.ENDPOINT || "").trim().replace(/\/+$/, "");
const MODEL_ENV = (env.MODEL || "").trim();
const MINER_ENV = (env.MINER || "").trim();
const AUTO = !ENDPOINT;
const TURNS = Math.min(40, int(env.MULTI_TURNS || env.TURNS, 11));
const MAX_ESCROW_FLOP = num(env.MULTI_MAX_ESCROW_FLOP || env.ESCROW_FLOP, 3);
const MIN_ESCROW_ENV = num(env.MIN_ESCROW_FLOP, 0);
const MAX_TOKENS = int(env.MULTI_MAX_TOKENS, 1024);
const TABLE_CHARS = int(env.TABLE_CHARS_MT, 8000);
// A channel can settle at most (the miner's calibrated rate x the time that has passed) of G_n, and never more than rate x window in total.
// So the window is long (more G_n fit in one channel) and, before it is closed, the SDK waits up to turnTimeoutSeconds for the allowance
// to catch up with the verified work (150 s was not enough: the channel stayed unsettled and was refunded by timeout, with no G_n counted).
const WINDOW_SEC = int(env.WINDOW_SEC, 1500);
const LOCK_SEC = int(env.MAX_LOCK_SEC, 2400);
const TURN_TIMEOUT_SEC = int(env.TURN_TIMEOUT_SEC, 420);
const TURN_RACE_SEC = int(env.TURN_RACE_SEC, 600); // a safety net only: the SDK's own turn timeout (turnTimeoutSeconds) acts first. The first turn also includes opening the channel
const GN_PER_TOKEN_ENV = env.GN_PER_TOKEN ? BigInt(int(env.GN_PER_TOKEN, 100)) : 0n;
// upper bound of G_n per token (prompt + completion), only used to size the escrow check; a 14b model measured about 65, so 12 x billions of parameters keeps a wide margin
const gnPerToken = (model) => { if (GN_PER_TOKEN_ENV) return GN_PER_TOKEN_ENV; const m = String(model).match(/(\d+(?:\.\d+)?)\s*b\b/i); return BigInt(Math.max(60, Math.round(12 * (m ? Number(m[1]) : 14)))); };
const MAX_OPENS = int(env.MULTI_MAX_OPENS, 1); // channels one session may open: 1 = never roll over to a second channel
const MAX_MULT = num(env.MAX_FEE_MULTIPLIER, 100);
const RESERVE_FLOP = num(env.RESERVE_FLOP, 3);
const HUNT_SEC = int(env.MULTI_HUNT_SEC, 420); // keep going round the candidate miners this long, waiting for a free slot (a miner that says 'no free capacity' often frees one within seconds)
const INDEXER = String(env.INDEXER_URL || "https://flopmesh.com").split(",")[0].trim() || "https://flopmesh.com"; // the variable may hold a list: the first one is used
const RPC_LIST = String(env.RPC_URLS || "wss://testnet.flop.network,wss://flop-testnet-rpc.publicnode.com").split(",").map((x) => x.trim()).filter(Boolean);
const PENDING_FILE = ".pending-channels.json";
const flopToPlanck = (f) => BigInt(Math.round(f * 1e6)) * 10n ** 12n;
const fmtFlop = (p) => (Number(BigInt(p) / 10n ** 12n) / 1e6).toFixed(6);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const jsonSafe = (v) => JSON.stringify(v, (k, x) => (typeof x === "bigint" ? x.toString() : x instanceof Uint8Array ? `0x${Buffer.from(x).toString("hex").slice(0, 16)}…` : x));
const short = (s, n = 300) => String(s).replace(/\s+/g, " ").slice(0, n);
const hostOf = (u) => { try { return new URL(u).hostname; } catch { return String(u); } };
// Race a promise against a time limit; the timer is always cleared. (The old version left its timer running: it fired after the turn
// had succeeded and aborted the shared signal, which killed the next turn and the settlement.)
function withTimeout(promise, ms, label) {
  let timer;
  const limit = new Promise((_, rej) => { timer = setTimeout(() => rej(Object.assign(new Error(`${label} took longer than ${Math.round(ms / 1000)}s`), { raceTimeout: true })), ms); });
  return Promise.race([promise, limit]).finally(() => clearTimeout(timer));
}

// ==== RESILIENCE-BEGIN ====
const RECONNECT_SEC = int(env.RECONNECT_SEC, 300);   // how long one turn may stay unreachable before the session is dropped
const HEARTBEAT_SEC = int(env.HEARTBEAT_SEC, 15);
const MIN_TOKENS = 256;
const TURN_TARGET_SEC = int(env.TURN_TARGET_SEC === "0" ? 0 : env.TURN_TARGET_SEC, 100) * (env.TURN_TARGET_SEC === "0" ? 0 : 1);
const jitter = (ms) => Math.round(ms * (0.8 + Math.random() * 0.4));

// Reads an error and says what it is and what to do about it. retry=false means retrying cannot help.
//   chain: check/repair the chain connection first    offer: wait until the miner signs an offer again    probe: wait until the miner answers a ping
//   shrink: ask for fewer completion tokens           newId: use a new request id            recover: ask the session to re-read the journal
function classify(err) {
  const raw = String(err && err.message ? err.message : err);
  const m = raw.toLowerCase();
  const st = Number((raw.match(/(?:\u2192|->|http|status)\s*(\d{3})\b/i) || [])[1] || 0);
  if (err && err.raceTimeout) return { kind: "race-timeout", retry: false };
  if (/already opened .* channel/.test(m)) return { kind: "channel-limit", retry: false };
  if (/insufficient|not enough (free )?flop|balance too low|funds unavailable|cannot pay/.test(m)) return { kind: "funds", retry: false };
  if (/duplicate|already (used|seen|exists|processed)|replay/.test(m) && /request/.test(m)) return { kind: "duplicate", retry: true, newId: true, wait: 1 };
  if (/finalized head is|refusing to sign|assertfinalizedheadfresh/.test(m)) return { kind: "chain-stale", retry: true, chain: true, wait: 3 };
  if (/fee multiplier/.test(m)) return { kind: "fee", retry: true, chain: true, wait: 20 };
  if (/no miner-signed offer|pinned enclave|no live signed offer|bare open/.test(m)) return { kind: "no-offer", retry: true, wait: 20, max: 2 };
  if (st === 429 || /gpu_busy|too many requests|rate limit|\bbusy\b/.test(m)) return { kind: "busy", retry: true, wait: 6 };
  if (/inference deadline|deadline exceeded/.test(m)) return { kind: "deadline", retry: false };
  if (st === 502 || st === 503 || st === 504 || st === 500 || st === 408) return { kind: "miner-" + st, retry: true, probe: true, wait: 4 };
  if (/websocket|api-ws|disconnected|not connected|1006|1000:|rpc/.test(m)) return { kind: "chain-ws", retry: true, chain: true, wait: 3 };
  if (/fetch failed|econnreset|econnrefused|etimedout|enotfound|eai_again|epipe|socket hang up|terminated|network|und_err|aborted|took longer/.test(m)) return { kind: "network", retry: true, probe: true, wait: 3 };
  if (/session (is )?(closed|not open|aborted|ended)|channel (is )?(closed|not open)/.test(m)) return { kind: "session-state", retry: true, recover: true, wait: 3, max: 2 };
  if ([400, 401, 403, 404, 405, 413, 422].includes(st)) return { kind: "rejected-" + st, retry: false };
  return { kind: "unknown", retry: true, probe: true, wait: 5, max: 3 };
}

// Runs run(ctl) again and again while the error is one that can heal. The budget (default 5 minutes) starts at the FIRST failure and is
// reset by every success, so a long but working turn is never cut short. heal(c, leftMs, ctl) repairs what the error points at.
// Throws the last error (tagged e.cls, and e.gaveUp when the budget ran out).
async function resilient(label, run, heal, opts = {}) {
  const budgetMs = opts.budgetMs ?? RECONNECT_SEC * 1000;
  const scale = opts.waitScale ?? 1;
  const say = opts.log || console.log;
  const ctl = { idSuffix: 0, tries: 0 };
  const seen = {};
  let outageStart = 0;
  for (;;) {
    try {
      const out = await run(ctl);
      if (outageStart) say(`${label}: connection is back after ${Math.round((Date.now() - outageStart) / 1000)}s (${ctl.tries} retr${ctl.tries === 1 ? "y" : "ies"})`);
      return out;
    } catch (e) {
      const c = classify(e);
      e.cls = c;
      const why = short(e && e.message ? e.message : e, 220);
      if (!c.retry) throw e;
      seen[c.kind] = (seen[c.kind] || 0) + 1;
      if (c.max && seen[c.kind] > c.max) { say(`${label}: [${c.kind}] keeps coming back; not retrying`); throw e; }
      if (!outageStart) outageStart = Date.now();
      const left = budgetMs - (Date.now() - outageStart);
      if (left <= 0) { e.gaveUp = true; throw e; }
      ctl.tries++;
      say(`${label} failed [${c.kind}]; reconnecting, attempt ${ctl.tries}, ${Math.round(left / 1000)}s left of ${Math.round(budgetMs / 1000)}s: ${why}`);
      try { await heal(c, left, ctl); } catch (h) { say(`${label}: repair step failed: ${short(h && h.message ? h.message : h, 160)}`); }
      const left2 = budgetMs - (Date.now() - outageStart);
      if (left2 <= 0) { e.gaveUp = true; throw e; }
      const wait = Math.min(left2, jitter(Math.min(30, (c.wait || 3) * Math.pow(1.5, Math.min(ctl.tries, 6) - 1)) * 1000 * scale));
      await sleep(wait);
    }
  }
}
// ==== RESILIENCE-END ====

// ---- failed miners are remembered in the same file spend.mjs uses, so the next pass ranks them out ----
const BAD_FILE = ".bad-miners.json";
function markBad(t, kind = "fail", secs = null) {
  try {
    if (!t || !t.miner) return;
    let b = {}; try { b = JSON.parse(readFileSync(BAD_FILE, "utf8")) || {}; } catch {}
    const key = t.miner + "|" + t.endpoint;
    if (b[key] && b[key].kind === "slow" && kind === "fail") return;
    b[key] = { t: Date.now(), kind, secs };
    writeFileSync(BAD_FILE, JSON.stringify(b));
  } catch {}
}

// ---- the chain: how old is the finalized head, is the websocket up, bring it back ----
async function chainAgeSec(api) {
  try {
    const head = await withTimeout(api.rpc.chain.getFinalizedHead(), 8000, "finalized head");
    const at = await withTimeout(api.at(head), 8000, "api.at");
    const now = await withTimeout(at.query.timestamp.now(), 8000, "timestamp");
    return (Date.now() - Number(now.toString())) / 1000;
  } catch { return null; }
}
let reviving = false;
// A websocket that stays down is brought back by hand (a manual disconnect() switches the library's own reconnect off, so this also covers that)
async function reviveChain(ctx, force = false) {
  if (reviving) return;
  reviving = true;
  try {
    const api = ctx.api;
    if (force) { console.log("chain: the node is lagging; reconnecting the websocket"); try { await withTimeout(api.disconnect(), 8000, "disconnect"); } catch {} }
    else if (api.isConnected) return;
    else if (ctx.downSince && Date.now() - ctx.downSince < 10000) return; // the library reconnects by itself first
    else console.log("chain: websocket is down; reconnecting");
    await withTimeout(api.connect(), 25000, "reconnect");
    ctx.downSince = 0;
  } catch (e) { console.log("chain: reconnect failed: " + short(e && e.message ? e.message : e, 120)); }
  finally { reviving = false; }
}
// Waits until the finalized head is fresh enough to sign on (the SDK refuses above 16 s). Returns false when it stays stale.
async function ensureChainFresh(ctx, maxWaitMs, okSec = 10) {
  const t0 = Date.now();
  let stale = 0;
  for (;;) {
    if (!ctx.api.isConnected) ctx.downSince = ctx.downSince || Date.now(); else ctx.downSince = 0;
    const age = await chainAgeSec(ctx.api);
    if (age !== null && age <= okSec) return true;
    if (Date.now() - t0 >= maxWaitMs) return false;
    if (age === null || !ctx.api.isConnected) await reviveChain(ctx);
    else if (++stale % 15 === 0) await reviveChain(ctx, true); // about 30 s of a lagging node
    await sleep(2000);
  }
}

// ---- the heartbeat: while the session lives, ping the chain and the miner; log only changes; bring the websocket back ----
function startHeartbeat(ctx, cc, endpoint) {
  const st = { minerBad: 0, minerOkAt: Date.now(), ageSec: null, ms: null, stopped: false };
  let busy = false, n = 0;
  const tick = async () => {
    if (st.stopped || busy) return;
    busy = true;
    try {
      n++;
      if (!ctx.api.isConnected) ctx.downSince = ctx.downSince || Date.now(); else ctx.downSince = 0;
      if (ctx.downSince && Date.now() - ctx.downSince > 10000) await reviveChain(ctx);
      st.ageSec = await chainAgeSec(ctx.api);
      const t0 = Date.now();
      try {
        await withTimeout(cc.requestSessionInfoProof(endpoint), 10000, "miner ping");
        st.ms = Date.now() - t0; st.minerOkAt = Date.now();
        if (st.minerBad) console.log(`heartbeat: the miner answers again (${st.ms} ms)`);
        st.minerBad = 0;
      } catch (e) {
        st.minerBad++;
        if (st.minerBad === 1 || st.minerBad % 4 === 0) console.log(`heartbeat: the miner does not answer (${st.minerBad} in a row, last answer ${Math.round((Date.now() - st.minerOkAt) / 1000)}s ago): ${short(e && e.message ? e.message : e, 100)}`);
      }
      if (n % 4 === 0) console.log(`heartbeat: chain head ${st.ageSec === null ? "unreadable" : st.ageSec.toFixed(1) + "s old"}, websocket ${ctx.api.isConnected ? "up" : "DOWN"}, miner ${st.minerBad ? "SILENT" : (st.ms ?? "?") + " ms"}`);
    } catch {} finally { busy = false; }
  };
  const timer = setInterval(tick, HEARTBEAT_SEC * 1000);
  if (timer.unref) timer.unref();
  return { st, stop() { st.stopped = true; clearInterval(timer); } };
}
// Waits until the miner answers a ping again. true when it does.
async function waitMinerBack(cc, endpoint, maxMs) {
  const t0 = Date.now();
  while (Date.now() - t0 < maxMs) {
    try { await withTimeout(cc.requestSessionInfoProof(endpoint), 10000, "miner ping"); return true; } catch {}
    await sleep(3000);
  }
  return false;
}

// The SDK's journal refuses a directory or file that group or others can reach. A directory made by `mkdir -p`, or restored from the cache,
// can have wider modes, so everything is locked down to the owner before the journal is opened.
function lockDown(p) {
  try {
    if (!existsSync(p)) return;
    const st = statSync(p);
    if (st.isDirectory()) { chmodSync(p, 0o700); for (const n of readdirSync(p)) lockDown(join(p, n)); }
    else chmodSync(p, 0o600);
  } catch {}
}
function stop(msg, code = 1) { console.error("MULTI STOP: " + msg); process.exit(code); }

// ---- channels that still need a refund: the same file the spend agent keeps, so its passes refund them when due ----
const nc = (x) => "0x" + String(x).replace(/^0x/i, "").toLowerCase();
function addPending(cid0) {
  try {
    const cid = nc(cid0);
    let a = []; try { a = JSON.parse(readFileSync(PENDING_FILE, "utf8")); } catch {}
    if (!Array.isArray(a)) a = [];
    if (!a.some((x) => x.cid === cid)) a.push({ cid, verified: false, t: Date.now(), dueAt: 0 });
    writeFileSync(PENDING_FILE, JSON.stringify(a));
  } catch {}
}

// ---- the conversation: a real table, then follow-up questions about it ----
function makeTable(chars) {
  const regions = ["East", "West", "North", "South", "Central"];
  const products = ["widget", "gadget", "sprocket", "cable", "valve", "sensor", "bracket", "gizmo"];
  const rnd = (a, b) => a + Math.floor(Math.random() * (b - a + 1));
  let csv = "date,region,product,units,unit_price,discount_pct,returns\n";
  let day = 0;
  while (csv.length < chars) {
    const d = new Date(Date.UTC(2026, 0, 1 + (day++ % 330))).toISOString().slice(0, 10);
    csv += `${d},${regions[rnd(0, 4)]},${products[rnd(0, 7)]}-${rnd(1, 9)},${rnd(1, 400)},${(Math.random() * 90 + 5).toFixed(2)},${rnd(0, 25)},${rnd(0, 20)}\n`;
  }
  return csv;
}
const QUESTIONS = [
  "Give an overview: total units and total revenue (units x unit_price x (1 - discount_pct/100)) for each region.",
  "Which product family has the highest revenue and which the lowest? Show the calculation for both.",
  "How do discounts relate to units sold? Compare rows with a discount above and below the median discount.",
  "Which region has the most returns relative to units sold? Rank all regions and explain the gaps.",
  "Find rows whose unit_price looks like an outlier and explain why each one stands out.",
  "Compute revenue by month and describe the trend, naming the best and the worst month.",
  "Which product and region pairs perform best? List the top five with their revenue.",
  "Suggest three pricing changes and estimate the effect of each one using figures from the table.",
  "Write a short risk list for the sales team based on returns and discounts, ordered by severity.",
  "Draft a plan to improve the weakest region, with measurable targets for the next quarter.",
  "Summarise everything we discussed in a table of key figures, then give one final recommendation.",
];
const SYSTEM = "You are a careful data analyst. Answer completely and concretely, using numbers from the table and from your earlier answers.";

async function connectApi(soft = false) {
  let last = "";
  for (let k = 0; k < 5; k++) {
    const url = RPC_LIST[k % RPC_LIST.length];
    try {
      // the preferred node first, the others behind it: when a node drops the socket the library moves on to the next one
      const rotated = RPC_LIST.slice(k % RPC_LIST.length).concat(RPC_LIST.slice(0, k % RPC_LIST.length));
      const provider = new WsProvider(rotated, 2500, {}, 20000);
      return await Promise.race([
        ApiPromise.create({ provider }),
        new Promise((_, rej) => setTimeout(() => rej(new Error("websocket connect timeout")), 60000)),
      ]);
    } catch (e) { last = short(e && e.message ? e.message : e, 120); console.log(`connect to ${url} failed: ${last}`); await sleep(5000); }
  }
  if (soft) return null;
  stop("the RPC does not answer (" + last + ")");
}

// ---- the model identity LongSession needs as input (proposed from the miner's own info proof, completed from the chain registry;
// LongSession re-checks all of it against the chain and the miner's signed proof before anything is bought) ----
const toBytes = (v) => (v instanceof Uint8Array ? v : typeof v === "string" && /^(0x)?[0-9a-fA-F]{64}$/.test(v) ? hexToU8a(v.startsWith("0x") ? v : "0x" + v) : null);

async function identityFromRegistry(api, model) {
  const registry = api.query.modelRegistry;
  if (!registry) return [];
  const want = model.toLowerCase();
  const tail = want.split("/").pop();
  const out = [];
  for (const [key, raw] of await registry.models.entries()) {
    if (!raw.isSome) continue;
    const e = raw.unwrap();
    const name = String((e.get ? e.get("modelName") : e.modelName) || "");
    if (!(name.toLowerCase() === want || name.split("/").pop().toLowerCase() === tail)) continue;
    if (e.status.toString() !== "Verified") continue;
    const modelHash = key.args[0].toU8a();
    const policies = await registry.allowedDecodePolicies(modelHash);
    if (!policies.isSome) continue;
    const allowed = Array.from(policies.unwrap(), (p) => p.toU8a());
    for (const precision of e.supportedPrecisions) {
      const root = await registry.measuredRoots(modelHash, precision);
      if (!root.isSome) continue;
      for (const decodePolicyHash of allowed) {
        out.push({ requestedSlug: model, registryModel: name, registryVersion: String((e.get ? e.get("version") : e.version) || ""), modelHash, measuredRoot: root.unwrap().toU8a(), decodePolicyHash, precision: Number(precision.index ?? 0) });
      }
    }
  }
  return out;
}

// returns { id, account } or null
async function buildIdentity(api, cc, endpoint, model) {
  let mi = {}, account = null;
  try {
    const req = await cc.requestSessionInfoProof(endpoint);
    const p = (req.proof && req.proof.proof) || req.proof || {};
    if (typeof p.account_id === "string") account = p.account_id;
    mi = p.model_identity || p.modelIdentity || {};
  } catch (e) { console.log("info proof request failed: " + short(e && e.message ? e.message : e, 160)); return null; }
  const pick = (...names) => { for (const n of names) if (mi[n] !== undefined && mi[n] !== null) return mi[n]; return undefined; };
  let id = {
    requestedSlug: pick("requested_slug", "requestedSlug") || model,
    registryModel: pick("registry_model", "registryModel"),
    registryVersion: pick("registry_version", "registryVersion"),
    modelHash: toBytes(pick("model_hash", "modelHash")),
    measuredRoot: toBytes(pick("measured_root", "measuredRoot")),
    decodePolicyHash: toBytes(pick("decode_policy_hash", "decodePolicyHash")),
    precision: pick("precision", "precision_code"),
    backendModelName: pick("backend_model_name", "backendModelName", "served_model_name"),
  };
  const missing = ["registryModel", "registryVersion", "modelHash", "measuredRoot", "decodePolicyHash", "precision"].filter((k) => id[k] === undefined || id[k] === null || id[k] === "");
  if (missing.length || typeof id.precision !== "number") {
    console.log("completing the identity from the chain registry (missing in the proof: " + (missing.join(", ") || "numeric precision") + ")");
    const cands = await identityFromRegistry(api, model);
    const match = cands.filter((c) => !id.modelHash || u8aToHex(c.modelHash) === u8aToHex(id.modelHash));
    if (match.length !== 1) { console.log(`registry candidates for ${model}: ${cands.length}; matching the miner: ${match.length}`); return null; }
    id = { ...match[0], backendModelName: id.backendModelName, requestedSlug: id.requestedSlug };
  }
  if (!id.backendModelName) id.backendModelName = id.registryModel || model;
  return { id, account };
}

// The miner's own signed offer (POST /session/offer): minimum escrow and turn limit. One call; the answer is only read.
function rawOrFlop(v) { const t = String(v).replace(/,/g, "").trim(); return t.includes(".") ? BigInt(Math.round(Number(t) * 1e6)) * 10n ** 12n : BigInt(t); }
async function probeOffer(endpoint) {
  try {
    const res = await fetch(endpoint + "/session/offer", { method: "POST", headers: { "content-type": "application/json", accept: "application/json", "user-agent": "flop-testnet-agent/1.0" }, body: "{}", signal: AbortSignal.timeout(10000) });
    const text = await res.text();
    let j = null; try { j = JSON.parse(text); } catch {}
    const o = j && ((j.offer && typeof j.offer === "object" ? j.offer : null) || (Array.isArray(j.data) && j.data[0] && j.data[0].offer) || (j.minEscrow != null ? j : null));
    if (res.status !== 200 || !o || o.minEscrow == null) return { offer: null, why: `HTTP ${res.status} ${short(text, 120)}` };
    return { offer: { minEscrow: rawOrFlop(o.minEscrow), maxTurns: Number(o.maxTurns || 0), maxDuration: Number(o.maxDuration || 0) }, why: "ok" };
  } catch (e) { return { offer: null, why: "no answer: " + short(e && e.message ? e.message : e, 100) }; }
}


// The miner is asked to confirm BEFORE a channel can be opened. Nothing here buys anything.
//  1) the chain is fresh and the fee multiplier is acceptable (the SDK refuses to sign on a stale head; a log lost a whole session to that)
//  2) the miner answers a live info-proof request, says it is ready, is the account we expect, and answers fast enough
//  3) the miner signs an offer again right now (its slot was free a moment ago; it may be gone) at a price within the ceiling
//  4) the chain also shows free capacity for it, and the miner has FLOP for its own evidence fees
// returns { ok, why, transient, note }
const CONFIRM_OFFER = env.CONFIRM_OFFER === "1"; // off by default: every signed offer the miner hands out can hold one of its few slots
async function confirmMiner(ctx, t, miner, ceiling) {
  const { api, cc } = ctx;
  const endpoint = t.endpoint;
  if (!(await ensureChainFresh(ctx, 60000))) return { ok: false, why: "the chain head is stale (the node is lagging)", transient: true };
  try {
    const nfm = await api.query.transactionPayment.nextFeeMultiplier();
    const mult = Number(BigInt(nfm.toString()) / 10n ** 15n) / 1000;
    if (SEND && mult > MAX_MULT) return { ok: false, why: `fee multiplier ${mult.toFixed(1)}x is above ${MAX_MULT}x`, transient: true };
  } catch {}
  let ms = 0;
  try {
    const t1 = Date.now();
    const req = await withTimeout(cc.requestSessionInfoProof(endpoint), 12000, "info proof");
    ms = Date.now() - t1;
    const p = (req.proof && req.proof.proof) || req.proof || {};
    if (req.ready === false || p.ready === false) return { ok: false, why: "the miner says it is not ready", transient: true };
    if (typeof p.account_id === "string") {
      const acct = encodeAddress(hexToU8a(p.account_id.startsWith("0x") ? p.account_id : "0x" + p.account_id), 42);
      if (acct !== miner) return { ok: false, why: `the miner proves ${acct.slice(0, 8)}..., not ${miner.slice(0, 8)}...`, transient: false };
    }
  } catch (e) { return { ok: false, why: "no live info proof: " + short(e && e.message ? e.message : e, 120), transient: true }; }
  if (ms > 8000) return { ok: false, why: `its info proof took ${ms} ms`, transient: true };
  let note = `info proof ${ms} ms`;
  if (CONFIRM_OFFER) {
    const po = await probeOffer(endpoint);
    if (!po.offer) return { ok: false, why: `it no longer signs an offer (${po.why})`, transient: true };
    if (po.offer.minEscrow > ceiling) return { ok: false, why: `its minimum escrow rose to ${fmtFlop(po.offer.minEscrow)} FLOP, above the ceiling`, transient: false };
    note += `, offer ok (minimum ${fmtFlop(po.offer.minEscrow)} FLOP)`;
  }
  try {
    const fn = cc.readMinerCapacity || (sdk.computeChannel && sdk.computeChannel.readMinerCapacity);
    if (typeof fn === "function") {
      const head = await api.rpc.chain.getFinalizedHead();
      const cap = await fn(api, miner, head.toHex());
      if (cap && cap.fits === false) return { ok: false, why: `no free capacity on the chain (${cap.reason || "does not fit"})`, transient: true };
      note += ", capacity free";
    }
  } catch {}
  try {
    const mfree = (await api.query.system.account(miner)).data.free.toBigInt();
    if (mfree < flopToPlanck(3)) return { ok: false, why: `its own balance ${fmtFlop(mfree)} FLOP is too low for evidence fees`, transient: true };
  } catch {}
  return { ok: true, note };
}

// One miner: returns { status: "skip" | "ok" | "cost" | "nofunds", ... }. "skip" means nothing was bought.
async function attempt(ctx, t) {
  const { api, pair, cc, Submitter, genesis } = ctx;
  const model = t.model || MODEL_ENV;
  const tag = `${t.miner ? t.miner.slice(0, 8) + "..." : "miner"} at ${hostOf(t.endpoint)} (${model})`;
  console.log(`--- ${tag}`);
  const quiet = ctx.pass > 1; // from the second round on only a miner that becomes usable is worth a line
  const skip = (why, transient = false, weight = 1) => { if (!quiet || !transient) console.log(`skipping ${tag}: ${why}`); return { status: "skip", transient, weight }; };

  // 1) the miner's own offer first: it is cheap and it says whether the miner has a free slot right now
  const po = await probeOffer(t.endpoint);
  const offer = po.offer;
  if (!offer && AUTO) return skip(`no signed offer right now (${po.why})`, !/HTTP 404/.test(po.why), /no answer|HTTP 50[0-9]/.test(po.why) && !/HTTP 503/.test(po.why) ? 10 : 1); // a host that times out or is broken is dropped after a few rounds
  let floor = offer ? offer.minEscrow : 0n;
  if (MIN_ESCROW_ENV > 0 && flopToPlanck(MIN_ESCROW_ENV) > floor) floor = flopToPlanck(MIN_ESCROW_ENV);
  if (floor === 0n) { floor = flopToPlanck(1.0); console.log("its minimum escrow is unknown: using 1.0 FLOP"); }
  let ceiling = flopToPlanck(MAX_ESCROW_FLOP);
  if (floor > ceiling) {
    if (AUTO) return skip(`its minimum escrow ${fmtFlop(floor)} FLOP is above the ceiling ${fmtFlop(ceiling)} FLOP`);
    ceiling = (floor * 105n) / 100n;
    console.log(`its minimum ${fmtFlop(floor)} FLOP is above the ceiling: raised to ${fmtFlop(ceiling)} FLOP`);
  }
  if (offer && offer.maxTurns > 0 && offer.maxTurns < TURNS) {
    if (AUTO) return skip(`its offer allows only ${offer.maxTurns} turns, fewer than ${TURNS}`);
    console.log(`warning: the offer allows only ${offer.maxTurns} turns, fewer than ${TURNS}`);
  }
  // 2) only a miner that can take a session now gets the heavier checks
  const idr = await buildIdentity(api, cc, t.endpoint, model);
  if (!idr) return skip("its model identity could not be built", true);
  const miner = idr.account ? encodeAddress(hexToU8a(idr.account.startsWith("0x") ? idr.account : "0x" + idr.account), 42) : (t.miner || "");
  if (!miner) return skip("its address could not be read");
  if (t.miner && t.miner !== miner) {
    if (!AUTO) return skip(`the endpoint proves ${miner}, not ${t.miner}`);
    // the public list paired this host with another address; the host's own signed proof decides (LongSession checks it on the chain)
    console.log(`the list said ${t.miner.slice(0, 8)}..., the endpoint proves ${miner.slice(0, 8)}...: using the address it proves`);
  }
  console.log(`escrow floor ${fmtFlop(floor)} FLOP, ceiling ${fmtFlop(ceiling)} FLOP` + (offer ? `; its offer allows ${offer.maxTurns} turns` : ""));
  const free = (await api.query.system.account(pair.address)).data.free.toBigInt();
  // what this miner will really ask is its floor (the ceiling is only a limit); the channel count of one session is MAX_OPENS
  const need = floor * BigInt(MAX_OPENS) + flopToPlanck(RESERVE_FLOP);
  if (SEND && free < need) {
    console.log(`not enough free FLOP: ${fmtFlop(free)} FLOP free, this miner needs ${fmtFlop(floor)} FLOP of escrow plus ${RESERVE_FLOP} FLOP kept for fees`);
    return { status: "nofunds" };
  }

  mkdirSync(".flop-journal", { recursive: true, mode: 0o700 });
  lockDown(".flop-journal");
  lockDown(join(homedir(), ".flop"));
  const journal = new cc.FileSpendJournal(".flop-journal", genesis, pair.address);
  const submitter = new Submitter(api, pair, true); // third argument: wait for finality, which LongSession requires of a spending submitter
  let opens = 0;
  const cfg = {
    api, submitter, journal,
    miner, endpoint: t.endpoint, modelIdentity: idr.id,
    windowSeconds: WINDOW_SEC, maxLockSeconds: LOCK_SEC,
    maxChannelPlanck: ceiling, minChannelPlanck: floor, topUpPlanck: "required",
    budgetPlanck: ceiling * 1000n, // lifetime ceiling of the journal (it counts every channel ever opened); the real limit per run is MAX_OPENS below
    maxFeeMultiplierRaw: BigInt(Math.round(MAX_MULT * 1000)) * 10n ** 15n,
    maxTurns: Math.max(TURNS + 1, 2),
    worstCaseTurnGn: (envelope) => {
      const chars = jsonSafe(envelope.messages || []).length;
      return (BigInt(Math.ceil(chars / 3)) + BigInt(envelope.max_tokens || MAX_TOKENS)) * gnPerToken(model);
    },
    turnTimeoutSeconds: TURN_TIMEOUT_SEC,
    indexerUrl: INDEXER,
    beforeSpend: async (kind) => {
      console.log(`about to spend (${kind}) [+${Math.round((Date.now() - tStart) / 1000)}s]`);
      if (/open/i.test(String(kind)) && ++opens > MAX_OPENS) throw new Error(`this session already opened ${MAX_OPENS} channel(s); it will not open another`);
    },
  };
  let session;
  try { session = await cc.LongSession.open(cfg); }
  catch (e) { return skip("LongSession.open refused (nothing was bought): " + short(e && e.message ? e.message : e, 300)); }
  console.log("LongSession opened (the miner and model were verified; nothing is bought until a turn needs it)");

  const noteChannel = (id) => { if (id) console.log(`CHANNEL: ${id}`); };
  const report = (label, r) => {
    if (!r) return;
    console.log(`${label}: debited ${fmtFlop(r.debited || 0n)} FLOP; unresolved ${(r.unresolved || []).length}; channels ${(r.channels || []).length}`);
    for (const c of r.channels || []) {
      const cid = c.channel || c.channelId || c.id;
      noteChannel(cid);
      if (cid && !/closed|settled/i.test(String(c.state || ""))) addPending(cid); // the spend agent refunds it when the chain allows
      const safe = Object.fromEntries(Object.entries(c).filter(([k]) => !/seed|secret|key|mnemonic/i.test(k))); // private session material is never printed
      console.log("  " + short(jsonSafe(safe), 300));
    }
  };
  // 3) ask the miner to confirm, right before anything can be bought: chain fresh, miner alive and the right one, still offering a slot at a price we accept, capacity free
  const conf = await confirmMiner(ctx, t, miner, ceiling);
  if (!conf.ok) { try { await session.close(); } catch {} return skip(`the miner did not confirm (${conf.why}); nothing was bought`, conf.transient); }
  console.log(`miner confirmed: ${conf.note}`);
  let startDebited = 0n;
  try { const r0 = await session.recover(); startDebited = BigInt(r0.debited || 0n); report("journal on start", r0); } catch (e) { console.log("recover on start failed: " + short(e && e.message ? e.message : e, 200)); }

  const tStart = Date.now();
  const table = makeTable(TABLE_CHARS);
  const messages = [{ role: "system", content: SYSTEM }];
  let curTokens = MAX_TOKENS; // shrinks when the miner reports its inference deadline
  const makeEnvelope = (userText) => ({ version: "flop.chat-turn.v2", model, messages: [...messages, { role: "user", content: userText }], max_tokens: curTokens });
  const firstUser = `Here is a sales table in CSV form.\n${table}\nQuestion 1: ${QUESTIONS[0]}`;

  if (!SEND) {
    try {
      const env1 = makeEnvelope(firstUser);
      if (typeof cc.validateChatTurnEnvelope === "function") cc.validateChatTurnEnvelope(env1);
      const q = await session.previewTurn(env1);
      console.log("DRY RUN quote for the first turn: " + (q ? `${q.method}, escrow ${fmtFlop(q.amount)} FLOP` : "nothing to buy right now"));
    } catch (e) { console.log("DRY RUN quote failed: " + short(e && e.message ? e.message : e, 300)); }
    try { await session.close(); } catch {}
    return { status: "ok", dry: true };
  }

  let sumGn = 0n, done = 0, streamed = "", lastChannel = null, emptyStreak = 0, fatal = null;
  const t0 = Date.now();
  const stamp = String(Date.now());
  const hb = startHeartbeat(ctx, cc, t.endpoint);

  // what each kind of error gets before the turn is tried again
  const heal = async (c, leftMs, ctl) => {
    if (c.shrink && curTokens > MIN_TOKENS) { curTokens = Math.max(MIN_TOKENS, Math.floor(curTokens / 2)); console.log(`  repair: the miner hit its inference deadline, asking for at most ${curTokens} tokens from now on`); }
    if (c.newId) { ctl.idSuffix++; console.log("  repair: using a new request id"); }
    if (c.recover) { try { const r = await withTimeout(session.recover(), 60000, "recover"); console.log(`  repair: journal re-read (debited ${fmtFlop(r.debited || 0n)} FLOP, channels ${(r.channels || []).length})`); } catch (e) { console.log("  repair: recover failed: " + short(e && e.message ? e.message : e, 120)); } }
    const fresh = await ensureChainFresh(ctx, Math.min(leftMs, c.chain ? 60000 : 15000));
    if (!fresh) console.log("  repair: the chain head is still stale; trying anyway");
    if (c.probe) {
      const back = await waitMinerBack(cc, t.endpoint, Math.min(leftMs, 45000));
      console.log(back ? "  repair: the miner answers again" : "  repair: the miner is still silent");
    }
  };

  try {
    for (let i = 0; i < TURNS; i++) {
      const userText = i === 0 ? firstUser : `Question ${i + 1}: ${QUESTIONS[i % QUESTIONS.length]}`;
      let envelope;
      const turnStart = Date.now();
      const res = await resilient(`turn ${i + 1}/${TURNS}`, async (ctl) => {
        envelope = makeEnvelope(userText);
        streamed = "";
        const rid = `multi-${stamp}-${i}` + (ctl.idSuffix ? `-r${ctl.idSuffix}` : "");
        return withTimeout(
          session.turn(envelope, { requestId: rid, onText: (x) => { x = String(x); streamed = x.startsWith(streamed) ? x : streamed + x; } }),
          TURN_RACE_SEC * 1000, `turn ${i + 1}`);
      }, heal);
      if (res.channelId !== lastChannel) noteChannel(res.channelId);
      lastChannel = res.channelId;
      const rc = res.receipt || {};
      if (i === 0) console.log("receipt keys: " + Object.keys(rc).join(", "));
      const gnKey = Object.keys(rc).find((k) => /^g_?n$/i.test(k));
      const gn = gnKey && typeof rc[gnKey] === "bigint" ? rc[gnKey] : 0n;
      sumGn += gn; done++;
      if (TURN_TARGET_SEC > 0) {
        const ct = Number(rc.completionTokens), lat = Number(rc.latencyMs);
        const secs = i > 0 ? (Date.now() - turnStart) / 1000 : (lat > 0 ? lat / 1000 : NaN); // turn 1 includes opening the channel, so the miner's own latency is used there
        if (ct > 0 && secs > 0) {
          const cap = Math.max(MIN_TOKENS, Math.floor((ct / secs) * TURN_TARGET_SEC));
          if (cap < curTokens) { console.log(`  adapt: ${ct} tokens in ${secs.toFixed(0)}s (${(ct / secs).toFixed(1)} tok/s); next turns capped at ${cap} tokens (was ${curTokens})`); curTokens = cap; }
        }
      }
      console.log(`turn ${i + 1}/${TURNS} verified [+${Math.round((Date.now() - t0) / 1000)}s]: G_n ${gn}, total ${sumGn}, reply ${streamed.length} characters, context ${jsonSafe(envelope.messages).length} characters`);
      if (!streamed.trim()) {
        // the turn is paid and verified but carried no text: leave it out of the history and go on with the next question
        if (++emptyStreak >= 2) { console.log("two empty replies in a row; the conversation stops here"); break; }
        console.log("no reply text was streamed for this turn; going on with the next question");
        continue;
      }
      emptyStreak = 0;
      messages.push({ role: "user", content: userText }, { role: "assistant", content: streamed });
    }
  } catch (e) {
    const c = e && e.cls ? e.cls : classify(e);
    fatal = c.kind;
    console.log(`turn failed [${c.kind}]${e && e.gaveUp ? ` and stayed unreachable for ${RECONNECT_SEC}s: GIVING UP on this session` : ""}: ` + short(e && e.stack ? e.stack : e, 500));
    if ((e && e.gaveUp) || ["deadline", "channel-limit", "no-offer"].includes(c.kind)) { markBad(t, "fail"); console.log(`  this miner is set aside for a few hours (${c.kind})`); }
  }

  let rep = null;
  const closeLimit = TURN_TIMEOUT_SEC * 2 + 180;
  console.log(`closing the channel: the SDK waits until the miner's allowance covers the verified work and the settlement is final (up to about ${closeLimit}s)`);
  const hbClose = setInterval(() => console.log("  ... still closing"), 60000);
  const closeEnd = Date.now() + closeLimit * 1000;
  for (let k = 1; k <= 2 && !rep; k++) {
    try { rep = await withTimeout(session.close(), Math.max(30000, closeEnd - Date.now()), "close"); }
    catch (e) {
      const c = classify(e);
      console.log(`close failed (attempt ${k}) [${c.kind}]: ` + short(e && e.message ? e.message : e, 300));
      if ((e && e.raceTimeout) || !c.retry || Date.now() > closeEnd - 45000) break;
      await ensureChainFresh(ctx, 45000);
      await sleep(5000);
    }
  }
  if (!rep) { try { rep = await withTimeout(session.recover(), 120000, "recover"); console.log("close did not finish; the journal was re-read instead"); } catch (e) { console.log("recover after close failed: " + short(e && e.message ? e.message : e, 200)); } }
  clearInterval(hbClose);
  hb.stop();
  report("journal after close", rep);
  const debited = rep ? BigInt(rep.debited || 0n) - startDebited : 0n; // this run only
  const live = rep && (rep.channels || []).find((c) => lastChannel && nc(c.channel || c.channelId || c.id || "") === nc(lastChannel));
  const settled = !!live && /closed|settled/i.test(String(live.state || ""));
  console.log(`${done} of ${TURNS} turns verified; total G_n ${sumGn}; voucher about ${(Number(sumGn) * 2e-8).toFixed(4)}; ${Math.round((Date.now() - t0) / 1000)}s; channel ${live ? String(live.state) : "unknown"}`);
  if (done > 0 && settled) {
    console.log("SPEND OK");
    console.log(`miner: ${miner}`);
    console.log(`spent FLOP: ${fmtFlop(debited)}`);
    console.log(`channel: ${lastChannel}`);
    console.log(`turns: ${done}; total G_n: ${sumGn}`);
    return { status: "ok", done, sumGn };
  }
  if (fatal === "funds") return { status: "nofunds" };
  if (done > 0) console.log(`SESSION NOT SETTLED: ${done} turns were verified but the channel is not closed, so it will be refunded by timeout and its G_n will not count`);
  return { status: debited > 0n ? "cost" : "skip" };
}

async function main() {
  if (!AUTO && !MODEL_ENV) stop("MODEL is required together with ENDPOINT");
  const phrase = (env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  console.log("Wallet address:", pair.address);

  let targets;
  if (AUTO) {
    try { targets = JSON.parse(readFileSync(".candidates.json", "utf8")); } catch { targets = []; }
    if (!targets.length) stop("auto mode needs .candidates.json (run spend.mjs with CANDIDATES_ONLY=1 first)", 0);
  } else targets = [{ endpoint: ENDPOINT, model: MODEL_ENV, miner: MINER_ENV }];
  console.log(`Mode: ${SEND ? "WILL PAY" : "dry run (nothing is bought)"}; ${AUTO ? `auto, ${targets.length} candidate miner(s)` : "manual miner"}; ${TURNS} turns; escrow ceiling ${MAX_ESCROW_FLOP} FLOP; max tokens ${MAX_TOKENS}`);

  const cc = sdk.computeChannel;
  if (!cc || !cc.LongSession || !cc.FileSpendJournal) stop("this SDK has no computeChannel.LongSession / FileSpendJournal");
  const Submitter = cc.FlopChainSubmitter || sdk.FlopChainSubmitter;
  if (!Submitter) stop("FlopChainSubmitter is not exported by this SDK");

  const api = await connectApi();
  const genesis = api.genesisHash.toHex();
  const free = (await api.query.system.account(pair.address)).data.free.toBigInt();
  console.log(`genesis ${genesis.slice(0, 12)}...; free balance ${fmtFlop(free)} FLOP`);

  // very expensive network: sessions mostly fail and every failure costs fees, so wait (the workflow sleeps and tries again)
  try {
    const nfm = await api.query.transactionPayment.nextFeeMultiplier();
    const mult = Number(BigInt(nfm.toString()) / 10n ** 15n) / 1000;
    console.log(`fee multiplier now: ${mult.toFixed(1)}x (ceiling ${MAX_MULT}x)`);
    if (SEND && mult > MAX_MULT) { console.log(`the network fee multiplier is above the ceiling (${mult.toFixed(1)}x > ${MAX_MULT}x); nothing is opened`); await api.disconnect(); return; }
  } catch {}

  const ctx = { api, pair, cc, Submitter, genesis, pass: 1 };
  // Hunt for a free slot: go round the candidates again and again (HTTP only, nothing is bought) until one can take the session.
  // A miner is dropped from the hunt when it can never fit (minimum escrow too high, too few turns, no offer route) or fails twice.
  const entries = targets.map((t) => ({ t, dead: false, fails: 0 }));
  const deadline = Date.now() + (SEND ? HUNT_SEC : 0) * 1000;
  let costly = 0, result = null, stopAll = false;
  while (!result && !stopAll) {
    let retry = false;
    for (const e of entries) {
      if (e.dead) continue;
      // the websocket may have dropped between two miners: give the library a few seconds to reconnect, then make a new connection
      for (let w = 0; w < 4 && !ctx.api.isConnected; w++) await sleep(2000);
      if (!ctx.api.isConnected) {
        console.log("the chain websocket is down; making a new connection");
        try { await ctx.api.disconnect(); } catch {}
        const na = await connectApi(true);
        if (!na) { console.log("no websocket right now; trying again shortly"); retry = true; await sleep(5000); continue; }
        ctx.api = na;
      }
      let r;
      try { r = await attempt(ctx, e.t); }
      catch (err) { console.log("attempt failed: " + short(err && err.stack ? err.stack : err, 300)); r = { status: "skip", transient: true }; }
      if (r.status === "ok") { result = r; break; }
      if (r.status === "nofunds") { stopAll = true; break; }
      if (r.status === "cost") { markBad(e.t, "fail"); e.dead = true; costly++; if (costly >= 2) { console.log("two sessions in a row cost money without a settled result: stopping this pass"); stopAll = true; break; } }
      if (r.status === "skip") {
        if (!r.transient) e.dead = true;
        else if ((e.fails += (r.weight || 1)) >= 40) e.dead = true;
        else retry = true;
      }
    }
    if (result || stopAll || !retry || Date.now() >= deadline) break;
    ctx.pass++;
    console.log(`no free slot yet: ${entries.filter((e) => !e.dead).length} miner(s) still in the hunt; trying again (${Math.max(0, Math.round((deadline - Date.now()) / 1000))}s left)`);
    await sleep(5000);
  }
  try { await ctx.api.disconnect(); } catch {}
  if (!result) console.log("SOFT STOP: no miner could run a multi-turn session in this pass; will try again");
}

main().then(() => process.exit(0)).catch((e) => stop(short(e && e.stack ? e.stack : e, 800)));
