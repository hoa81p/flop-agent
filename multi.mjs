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
const WINDOW_SEC = int(env.WINDOW_SEC, 2100); // channel window: slow miners need time; the escrow comes back at its end if the session fails
const LOCK_SEC = int(env.MAX_LOCK_SEC, 3000);
const TURN_TIMEOUT_SEC = int(env.TURN_TIMEOUT_SEC, 300); // the SDK's limit for ONE turn (a turn that sends nothing for this long is dead)
const DEAD_AFTER_MS = 5 * 60 * 1000; // no chain connection, or nothing from the miner, for this long: the channel is abandoned
const GN_PER_TOKEN_ENV = env.GN_PER_TOKEN ? BigInt(int(env.GN_PER_TOKEN, 100)) : 0n;
// upper bound of G_n per token (prompt + completion), only used to size the escrow check; a 14b model measured about 65, so 12 x billions of parameters keeps a wide margin
const gnPerToken = (model) => { if (GN_PER_TOKEN_ENV) return GN_PER_TOKEN_ENV; const m = String(model).match(/(\d+(?:\.\d+)?)\s*b\b/i); return BigInt(Math.max(60, Math.round(12 * (m ? Number(m[1]) : 14)))); };
const MAX_OPENS = int(env.MULTI_MAX_OPENS, 1); // channels one session may open: 1 = never roll over to a second channel
const MAX_MULT = num(env.MAX_FEE_MULTIPLIER, 100);
const RESERVE_FLOP = num(env.RESERVE_FLOP, 3);
const HUNT_SEC = int(env.MULTI_HUNT_SEC, 420); // keep going round the candidate miners this long, waiting for a free slot (a miner that says 'no free capacity' often frees one within seconds)
const INDEXER = String(env.INDEXER_URL || "https://flopmesh.com").split(",")[0].trim() || "https://flopmesh.com"; // the variable may hold a list: the first one is used
const RPC_LIST = String(env.RPC_URLS || "wss://testnet.flop.network,wss://flop-testnet.api.onfinality.io/public-ws,wss://flop-testnet-rpc.publicnode.com").split(",").map((x) => x.trim()).filter(Boolean);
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
  const limit = new Promise((_, rej) => { timer = setTimeout(() => rej(new Error(`${label} took longer than ${Math.round(ms / 1000)}s`)), ms); });
  return Promise.race([promise, limit]).finally(() => clearTimeout(timer));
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

// ---- what this agent has learned about each miner (kept between runs in the Actions cache) ----
const STATS_FILE = ".multi-stats.json";
function loadStats() { try { return JSON.parse(readFileSync(STATS_FILE, "utf8")) || {}; } catch { return {}; } }
function saveStats(all) { try { writeFileSync(STATS_FILE, JSON.stringify(all)); } catch {} }
function noteMiner(key, patch) { const all = loadStats(); all[key] = { ...(all[key] || {}), ...patch, t: Date.now() }; saveStats(all); }
const BAD_HOURS = 6;

// ---- what an error means, so the agent can decide by itself what to do ----
function classify(msg) {
  const m = String(msg);
  if (/inference deadline exceeded|TurnTimeoutError|deadline exceeded/i.test(m)) return "deadline";   // the miner ran out of its own time: ask for a shorter answer
  if (/CHANNEL_BUDGET_EXCEEDED|lifetime budget|TARIFF_EXCEEDS|CALIBRATED_ALLOWANCE|already opened|would pass|exceeds escrow/i.test(m)) return "finish"; // the channel is full: settle what is verified
  if (/\b(502|503|504|429)\b|fetch failed|ECONN|ENOTFOUND|EAI_AGAIN|ETIMEDOUT|EPIPE|socket|terminated|network|disconnected|not connected|WebSocket|1006|UND_ERR|AbortError|aborted/i.test(m)) return "connectivity";
  return "other";
}
function retryAfter(msg) { const m = String(msg).match(/retry_after_seconds"?\s*[:=]\s*(\d+)/i); return m ? Math.min(30, Number(m[1])) : 5; }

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

// One provider that knows ALL the RPC endpoints: when a socket drops, the library reconnects to the next endpoint by itself.
async function connectApi() {
  let last = "";
  for (let k = 0; k < 4; k++) {
    const order = RPC_LIST.length > 1 ? [...RPC_LIST.slice(k % RPC_LIST.length), ...RPC_LIST.slice(0, k % RPC_LIST.length)] : RPC_LIST[0];
    const provider = new WsProvider(order, 2500, {}, 20000);
    try {
      return await Promise.race([
        ApiPromise.create({ provider }),
        new Promise((_, rej) => setTimeout(() => rej(new Error("websocket connect timeout")), 60000)),
      ]);
    } catch (e) { last = short(e && e.message ? e.message : e, 120); console.log(`connect failed: ${last}`); try { await provider.disconnect(); } catch {} await sleep(5000); }
  }
  stop("the RPC does not answer (" + last + ")");
}

// Do not open a channel while the connection to the chain is flapping: wait until it has been steady for a while.
async function waitStable(ctx, steadyMs, maxWaitMs) {
  const t0 = Date.now();
  for (;;) {
    const steady = ctx.api.isConnected && Date.now() - ctx.lastDisc >= steadyMs;
    if (steady) return true;
    if (Date.now() - t0 > maxWaitMs) return false;
    await sleep(2000);
  }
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
  let mi = {}, account = null, ready = null;
  const tProof = Date.now();
  try {
    const req = await cc.requestSessionInfoProof(endpoint);
    const p = (req.proof && req.proof.proof) || req.proof || {};
    if (typeof p.account_id === "string") account = p.account_id;
    if (typeof p.ready === "boolean") ready = p.ready;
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
  return { id, account, ready, ms: Date.now() - tProof };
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

async function waitConnected(api, maxMs) {
  const t0 = Date.now();
  while (!api.isConnected && Date.now() - t0 < maxMs) await sleep(3000); // the library reconnects by itself (rotating through the endpoints)
  return api.isConnected;
}

// One miner: returns { status: "skip" | "ok" | "cost" | "nofunds", ... }. "skip" means nothing was bought.
async function attempt(ctx, t) {
  const { api, pair, cc, Submitter, genesis } = ctx;
  const model = t.model || MODEL_ENV;
  const host = hostOf(t.endpoint);
  const tag = `${t.miner ? t.miner.slice(0, 8) + "..." : "miner"} at ${host} (${model})`;
  console.log(`--- ${tag}`);
  const quiet = ctx.pass > 1; // from the second round on only a miner that becomes usable is worth a line
  const skip = (why, transient = false, weight = 1) => { if (!quiet || !transient) console.log(`skipping ${tag}: ${why}`); return { status: "skip", transient, weight }; };

  // what an earlier run taught about this miner
  const known = loadStats()[host] || {};
  if (known.badUntil && known.badUntil > Date.now()) return skip(`remembered as unreliable (${known.badWhy || "earlier failure"}) until ${new Date(known.badUntil).toISOString().slice(11, 16)} UTC`);

  // 1) confirm the miner BEFORE any channel is opened: its own offer (free slot, minimum escrow, turns) ...
  const po = await probeOffer(t.endpoint);
  const offer = po.offer;
  if (!offer && AUTO) return skip(`no signed offer right now (${po.why})`, !/HTTP 404/.test(po.why), /no answer|HTTP 50[0-9]/.test(po.why) && !/HTTP 503/.test(po.why) ? 10 : 1);
  let floor = offer ? offer.minEscrow : 0n;
  if (MIN_ESCROW_ENV > 0 && flopToPlanck(MIN_ESCROW_ENV) > floor) floor = flopToPlanck(MIN_ESCROW_ENV);
  if (known.minEscrow && flopToPlanck(known.minEscrow) > floor) floor = flopToPlanck(known.minEscrow); // a minimum this miner once told us about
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
  // 2) ... and its signed proof: identity, address, ready flag and how fast it answers
  const idr = await buildIdentity(api, cc, t.endpoint, model);
  if (!idr) return skip("its model identity could not be built", true);
  if (idr.ready === false) return skip("the miner reports that it is not ready", true);
  if (idr.ms > 8000) return skip(`its proof took ${idr.ms} ms to arrive`, true);
  const miner = idr.account ? encodeAddress(hexToU8a(idr.account.startsWith("0x") ? idr.account : "0x" + idr.account), 42) : (t.miner || "");
  if (!miner) return skip("its address could not be read");
  if (t.miner && t.miner !== miner) {
    if (!AUTO) return skip(`the endpoint proves ${miner}, not ${t.miner}`);
    console.log(`the list said ${t.miner.slice(0, 8)}..., the endpoint proves ${miner.slice(0, 8)}...: using the address it proves`);
  }
  console.log(`escrow floor ${fmtFlop(floor)} FLOP, ceiling ${fmtFlop(ceiling)} FLOP` + (offer ? `; its offer allows ${offer.maxTurns} turns` : "") + (known.avgTurnSec ? `; earlier runs: about ${known.avgTurnSec}s per turn` : ""));
  const free = (await api.query.system.account(pair.address)).data.free.toBigInt();
  const need = floor * BigInt(MAX_OPENS) + flopToPlanck(RESERVE_FLOP);
  if (SEND && free < need) {
    console.log(`not enough free FLOP: ${fmtFlop(free)} FLOP free, this miner needs ${fmtFlop(floor)} FLOP of escrow plus ${RESERVE_FLOP} FLOP kept for fees`);
    return { status: "nofunds" };
  }

  // a channel is only opened over a steady connection: a drop in the middle of the opening or the settlement is what orphans channels
  if (!(await waitStable(ctx, 45000, 180000))) return skip("the connection to the chain keeps dropping (not steady for 45 seconds); no channel is opened now", true);

  // ---- connection care: a heartbeat to the chain, reconnecting, and the 5-minute rule ----
  const live = { inTurn: false, lastFrame: Date.now(), outageSince: null, gaveUp: false, lastReconnect: 0, onGiveUp: null };
  const abandoned = new Promise((res) => { live.onGiveUp = res; });
  const ac = new AbortController();
  const giveUp = (why) => { if (live.gaveUp) return; live.gaveUp = true; console.log(`giving up this channel: ${why}`); try { ac.abort(); } catch {} live.onGiveUp && live.onGiveUp(); };
  const guard = (p) => Promise.race([p, abandoned.then(() => { throw new Error("abandoned: no connection for 5 minutes"); })]);
  const onDisc = () => { if (!live.outageSince) live.outageSince = Date.now(); };
  const onConn = () => { live.outageSince = null; };
  api.on("disconnected", onDisc); api.on("connected", onConn);
  if (!api.isConnected) onDisc();
  const heartbeat = setInterval(() => { if (api.isConnected) api.rpc.chain.getFinalizedHead().catch(() => {}); }, 15000);
  const watchdog = setInterval(() => {
    const now = Date.now();
    if (live.outageSince && now - live.outageSince > DEAD_AFTER_MS) giveUp("no connection to the chain for 5 minutes");
    else if (live.inTurn && now - live.lastFrame > DEAD_AFTER_MS) giveUp("the miner sent nothing for 5 minutes");
  }, 5000);
  const cleanup = () => { clearInterval(heartbeat); clearInterval(watchdog); try { api.off("disconnected", onDisc); api.off("connected", onConn); } catch {} };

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
    budgetPlanck: ceiling * 1000n, // lifetime ceiling of the journal (it counts every channel ever opened); the real limit per run is MAX_OPENS
    maxFeeMultiplierRaw: BigInt(Math.round(MAX_MULT * 1000)) * 10n ** 15n,
    maxTurns: Math.max(TURNS + 1, 2),
    worstCaseTurnGn: (envelope) => {
      const chars = jsonSafe(envelope.messages || []).length;
      return (BigInt(Math.ceil(chars / 3)) + BigInt(envelope.max_tokens || MAX_TOKENS)) * gnPerToken(model);
    },
    turnTimeoutSeconds: TURN_TIMEOUT_SEC,
    indexerUrl: INDEXER,
    turnSignal: ac.signal, // aborted only by giveUp(): the one deliberate way to abandon a channel
    beforeSpend: async (kind) => {
      console.log(`about to spend (${kind}) [+${Math.round((Date.now() - tStart) / 1000)}s]`);
      if (/open/i.test(String(kind)) && ++opens > MAX_OPENS) throw new Error(`this session already opened ${MAX_OPENS} channel(s); it will not open another`);
    },
  };
  const tStart = Date.now();
  let session;
  try { session = await cc.LongSession.open(cfg); }
  catch (e) { cleanup(); return skip("LongSession.open refused (nothing was bought): " + short(e && e.message ? e.message : e, 300)); }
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
  let startDebited = 0n;
  try { const r0 = await session.recover(); startDebited = BigInt(r0.debited || 0n); report("journal on start", r0); } catch (e) { console.log("recover on start failed: " + short(e && e.message ? e.message : e, 200)); }

  const table = makeTable(TABLE_CHARS);
  const messages = [{ role: "system", content: SYSTEM }];
  const makeEnvelope = (userText, maxTokens) => ({ version: "flop.chat-turn.v2", model, messages: [...messages, { role: "user", content: userText }], max_tokens: maxTokens });
  const firstUser = `Here is a sales table in CSV form.\n${table}\nQuestion 1: ${QUESTIONS[0]}`;

  if (!SEND) {
    try {
      const env1 = makeEnvelope(firstUser, MAX_TOKENS);
      if (typeof cc.validateChatTurnEnvelope === "function") cc.validateChatTurnEnvelope(env1);
      const q = await session.previewTurn(env1);
      console.log("DRY RUN quote for the first turn: " + (q ? `${q.method}, escrow ${fmtFlop(q.amount)} FLOP` : "nothing to buy right now"));
    } catch (e) { console.log("DRY RUN quote failed: " + short(e && e.message ? e.message : e, 300)); }
    try { await session.close(); } catch {}
    cleanup();
    return { status: "ok", dry: true };
  }

  // ---- the conversation: the agent decides by itself what to do about each problem ----
  let sumGn = 0n, done = 0, streamed = "", lastChannel = null, tokens = MAX_TOKENS, stopWhy = "";
  const turnSecs = [];
  const t0 = Date.now();
  const stamp = String(Date.now());
  for (let i = 0; i < TURNS && !live.gaveUp; i++) {
    const userText = i === 0 ? firstUser : `Question ${i + 1}: ${QUESTIONS[i % QUESTIONS.length]}`;
    const tTurn = Date.now();
    let res = null, tries = 0, deadlineHits = 0, outageStart = null;
    while (!res && !live.gaveUp) {
      const envelope = makeEnvelope(userText, tokens);
      streamed = ""; live.inTurn = true; live.lastFrame = Date.now();
      try {
        res = await guard(session.turn(envelope, { requestId: `multi-${stamp}-${i}-${tries}`, onText: (x) => { live.lastFrame = Date.now(); x = String(x); streamed = x.startsWith(streamed) ? x : streamed + x; } }));
      } catch (e) {
        const msg = String(e && e.message ? e.message : e);
        tries++;
        if (live.gaveUp) { stopWhy = "abandoned"; break; }
        const kind = classify(msg);
        if (kind === "connectivity") {
          if (!outageStart) outageStart = Date.now();
          if (Date.now() - outageStart > DEAD_AFTER_MS) { giveUp("could not reconnect within 5 minutes"); stopWhy = "no connection"; break; }
          console.log(`turn ${i + 1}: connection problem (${short(msg, 140)}); reconnecting and trying the turn again`);
          await waitConnected(api, Math.max(1000, DEAD_AFTER_MS - (Date.now() - outageStart)));
          await sleep(retryAfter(msg) * 1000);
          continue;
        }
        if (kind === "deadline" && deadlineHits < 2) {
          deadlineHits++; tokens = Math.max(256, Math.floor(tokens / 2));
          console.log(`turn ${i + 1}: the miner ran out of its own time; asking again for a shorter answer (${tokens} tokens)`);
          continue;
        }
        stopWhy = `${kind}: ${short(msg, 200)}`;
        console.log(`turn ${i + 1} cannot go on (${stopWhy}); the verified turns are settled instead`);
        break;
      } finally { live.inTurn = false; }
    }
    if (!res) break;
    if (res.channelId !== lastChannel) noteChannel(res.channelId);
    lastChannel = res.channelId;
    const rc = res.receipt || {};
    if (i === 0) console.log("receipt keys: " + Object.keys(rc).join(", "));
    const gnKey = Object.keys(rc).find((k) => /^g_?n$/i.test(k));
    const gn = gnKey && typeof rc[gnKey] === "bigint" ? rc[gnKey] : 0n;
    sumGn += gn; done++;
    const secs = Math.round((Date.now() - tTurn) / 1000);
    if (i > 0) turnSecs.push(secs); // the first turn also contains opening the channel
    console.log(`turn ${i + 1}/${TURNS} verified [+${Math.round((Date.now() - t0) / 1000)}s, this turn ${secs}s]: G_n ${gn}, total ${sumGn}, reply ${streamed.length} characters, context ${jsonSafe(envelope0(messages, userText)).length} characters, max tokens ${tokens}`);
    if (!streamed.trim()) { console.log("no reply text was streamed; the conversation cannot continue"); stopWhy = "empty reply"; break; }
    messages.push({ role: "user", content: userText }, { role: "assistant", content: streamed });
    // adapt to this miner's speed: slow turns get shorter answers, fast ones may grow back
    if (i > 0 && secs > 100) tokens = Math.max(256, Math.floor(tokens * 0.75));
    else if (i > 0 && secs < 50 && tokens < MAX_TOKENS) tokens = Math.min(MAX_TOKENS, Math.floor(tokens * 1.25));
  }
  live.inTurn = false;

  // ---- settlement: wait exactly as long as the miner's calibrated allowance needs, then close ----
  const lastCh = session.live && session.live.channelId ? session.live.channelId : null;
  if (done > 0 && !live.gaveUp) await waitAllowance(session, sumGn, live);
  let rep = null;
  console.log("closing the channel: settling the verified turns with the miner");
  const hb = setInterval(() => console.log("  ... still closing"), 60000);
  try { rep = await guard(session.close()); }
  catch (e) { console.log("close did not complete: " + short(e && e.message ? e.message : e, 300)); }
  clearInterval(hb);
  report("journal after close", rep);
  let liveRec = rep && (rep.channels || []).find((c) => lastChannel && nc(c.channel || c.channelId || c.id || "") === nc(lastChannel));
  let settled = !!liveRec && /closed|settled/i.test(String(liveRec.state || ""));
  // the miner may still settle after the SDK stopped waiting: look at the chain until the channel is closed or its own window is over
  if (!settled && done > 0 && lastChannel && !live.gaveUp) settled = await waitSettled(api, lastChannel, live);
  cleanup();

  const debited = rep ? BigInt(rep.debited || 0n) - startDebited : 0n; // this run only
  const avg = turnSecs.length ? Math.round(turnSecs.reduce((a, b) => a + b, 0) / turnSecs.length) : null;
  console.log(`${done} of ${TURNS} turns verified; total G_n ${sumGn}; voucher about ${(Number(sumGn) * 2e-8).toFixed(4)}; ${Math.round((Date.now() - t0) / 1000)}s; channel ${settled ? "closed" : liveRec ? String(liveRec.state) : "unknown"}`);
  // learn from this run
  if (settled) noteMiner(host, { badUntil: 0, badWhy: "", ...(avg ? { avgTurnSec: avg } : {}), okAt: Date.now() });
  else if (done === 0 || stopWhy) {
    const m = String(stopWhy).match(/minimum of ([0-9.]+) FLOP/i) || String(stopWhy).match(/minEscrowFlop"?\s*[:=]\s*"?([0-9.]+)/i);
    noteMiner(host, m ? { minEscrow: Number(m[1]), badUntil: 0 } : { badUntil: Date.now() + BAD_HOURS * 3600e3, badWhy: short(stopWhy || "no verified turn", 80), ...(avg ? { avgTurnSec: avg } : {}) });
  } else noteMiner(host, { badUntil: Date.now() + BAD_HOURS * 3600e3, badWhy: "channel not settled", ...(avg ? { avgTurnSec: avg } : {}) });

  if (done > 0 && settled) {
    console.log("SPEND OK");
    console.log(`miner: ${miner}`);
    console.log(`spent FLOP: ${fmtFlop(debited)}`);
    console.log(`channel: ${lastChannel}`);
    console.log(`turns: ${done}; total G_n: ${sumGn}`);
    return { status: "ok", done, sumGn };
  }
  if (done > 0) console.log(`SESSION NOT SETTLED: ${done} turns were verified but the channel is not closed, so it will be refunded by timeout and its G_n will not count`);
  return { status: debited > 0n ? "cost" : "skip" };
}

// the messages as they were sent in this turn (history plus the new question), for the size line
function envelope0(messages, userText) { return [...messages, { role: "user", content: userText }]; }

// Wait until the miner's calibrated allowance (rate x elapsed blocks) covers the verified G_n, so that closing does not have to guess a time.
async function waitAllowance(session, gnTotal, live) {
  try {
    const lv = session.live;
    if (!lv || !session.rt || typeof session.rt.channel !== "function") return;
    const first = await session.rt.channel(lv.channelId);
    const ch = first.channel;
    if (!ch || ch.state !== "Open") return;
    const cap = ch.snapshotCap === null || ch.currentCap === null ? 0n : (ch.snapshotCap < ch.currentCap ? ch.snapshotCap : ch.currentCap);
    if (cap <= 0n) return;
    const needBlocks = (gnTotal + cap - 1n) / cap; // elapsed blocks needed: G_n <= cap x elapsed
    if (needBlocks > ch.maxDuration) { console.log("the verified work is more than this channel can ever settle; closing with what is possible"); return; }
    let lastLog = 0;
    for (;;) {
      if (live.gaveUp) return;
      const r = await session.rt.channel(lv.channelId);
      if (!r.channel || r.channel.state !== "Open") return;
      const elapsed = r.block > ch.authoredOpenedAt ? r.block - ch.authoredOpenedAt : 1n;
      if (elapsed >= needBlocks) return;
      if (r.block > ch.openedAt + ch.maxDuration) return;
      const left = Number((needBlocks - elapsed) * (session.rt.blockMs || 1500n)) / 1000;
      if (Date.now() - lastLog > 30000) { lastLog = Date.now(); console.log(`waiting for the miner's allowance to cover the verified work: about ${Math.round(left)}s more`); }
      await sleep(5000);
    }
  } catch (e) { console.log("allowance check skipped: " + short(e && e.message ? e.message : e, 160)); }
}

// After closing: watch the chain until the channel is closed (the miner settled late) or its own window is over.
async function waitSettled(api, channelId, live) {
  let lastLog = 0;
  for (;;) {
    if (live.gaveUp) return false;
    try {
      const raw = await api.query.computeChannel.channels(channelId);
      if (raw.isNone) return false;
      const h = raw.unwrap().toHuman();
      const sf = h && h.state;
      const name = typeof sf === "string" ? sf : Object.keys(sf || {})[0] || "unknown";
      if (/Closed|Settled/i.test(name)) { console.log("the channel is closed on chain: settled"); return true; }
      const end = Number(String(h.openedAt || "0").replace(/,/g, "")) + Number(String((h.sla && h.sla.maxDuration) || "0").replace(/,/g, ""));
      const head = (await api.rpc.chain.getHeader()).number.toNumber();
      if (end && head > end) return false;
      if (Date.now() - lastLog > 60000) { lastLog = Date.now(); console.log(`channel is ${name} on chain; waiting for the miner to settle (window ends in about ${end ? Math.max(0, end - head) : "?"} blocks)`); }
    } catch {}
    await sleep(10000);
  }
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

  const ctx = { api, pair, cc, Submitter, genesis, pass: 1, lastDisc: 0 };
  api.on("disconnected", () => { ctx.lastDisc = Date.now(); });
  // Hunt for a free slot: go round the candidates again and again (HTTP only, nothing is bought) until one can take the session.
  // A miner is dropped from the hunt when it can never fit (minimum escrow too high, too few turns, no offer route) or fails twice.
  const statsAll = loadStats();
  const speedOf = (t) => { const x = statsAll[hostOf(t.endpoint)]; return x && x.avgTurnSec ? x.avgTurnSec : 100; };
  const entries = targets.map((t) => ({ t, dead: false, fails: 0 })).sort((x, y) => speedOf(x.t) - speedOf(y.t)); // faster miners first (stable: unknown ones keep the ranking order)
  const deadline = Date.now() + (SEND ? HUNT_SEC : 0) * 1000;
  let costly = 0, result = null, stopAll = false;
  while (!result && !stopAll) {
    let retry = false;
    for (const e of entries) {
      if (e.dead) continue;
      let r;
      try { r = await attempt(ctx, e.t); }
      catch (err) { console.log("attempt failed: " + short(err && err.stack ? err.stack : err, 300)); r = { status: "skip", transient: true }; }
      if (r.status === "ok") { result = r; break; }
      if (r.status === "nofunds") { stopAll = true; break; }
      if (r.status === "cost") { costly++; if (costly >= 2) { console.log("two sessions in a row cost money without a settled result: stopping this pass"); stopAll = true; break; } }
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
  try { await api.disconnect(); } catch {}
  if (!result) console.log("SOFT STOP: no miner could run a multi-turn session in this pass; will try again");
}

main().then(() => process.exit(0)).catch((e) => stop(short(e && e.stack ? e.stack : e, 800)));
