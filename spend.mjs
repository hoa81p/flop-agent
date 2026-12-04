// FLOP Testnet agent: pay one independent miner for an inference session.
// MAX_FLOP=all spends the whole free balance minus a fee reserve in one session.
// v4: each run looks for up to three miners that recently settled payments on the explorer
// and tries them one by one. Only when no such miner is ready does it look at other
// candidates. It probes with a tiny paid session first, uses a fresh websocket for every
// attempt, and fails softly (exit 0) when nothing is wrong with the wallet. Only a channel
// with an unknown outcome stops with exit 1.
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
const PROBE = (process.env.PROBE || "true").trim().toLowerCase() !== "false";
const SS58 = /\b5[1-9A-HJ-NP-Za-km-z]{46,47}\b/g;
const SKIP_HOSTS = /(^|\.)(github\.com|githubusercontent\.com|flop\.network|flop\.finance|flopscan\.io|polkadot\.js\.org|x\.com|twitter\.com|discord\.com|t\.me)$/;
const RESERVE = 3_500_000_000_000_000_000n; // keep 3.5 FLOP free for fees (one tx fee is about 2.66 FLOP) and refund calls
const MINER_FEE_MIN = 3_000_000_000_000_000_000n; // a miner needs about 3 FLOP free to pay its evidence fees
const REFUND_FEE_MIN = 20_000_000_000_000_000n; // 0.02 FLOP for one refund call
const PROBE_MIN = 5_000_000_000_000_000n; // 0.005 FLOP
const PROBE_MAX = 100_000_000_000_000_000n; // never probe with more than 0.1 FLOP
const SESSION_TIMEOUT_MS = 28 * 60 * 1000; // give up on one paid session after 28 minutes
const MAX_TRIES = 3; // miners tried in one session (one run of this script)
const BUDGET_MS = Number(process.env.BUDGET_MIN || 60) * 60 * 1000; // do not start a new miner after this long
const T0 = Date.now();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const stop = (m) => { console.error("STOP: " + m); process.exit(1); };
const soft = (m) => { console.log("SOFT STOP: " + m); process.exit(0); };
const hex = (u8) => Buffer.from(u8).toString("hex");
const idHex = (x) => (typeof x === "string" ? x.replace(/^0x/, "") : hex(x));
const fmt = (w) => (Number(w / 10_000_000_000_000n) / 100000).toFixed(5);
const num = (s) => Number(String(s).replace(/,/g, ""));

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
        console.log("not enough free FLOP for the refund fee");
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
  const sessions = (j?.work?.recentSessions || []).filter((s) => {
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
  return { ...c, paid: paidS.length, bad, ratio, ageMin, minEscrow, score: paidS.length * ratio };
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

// One paid session. Returns { ok: true, result } or { ok: false }.
// A channel with an unknown outcome stops the whole run with exit 1.
async function runOne(api, pair, c, esc, label) {
  let preparedId = null;
  const timer = { id: null };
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
        onPrepared: async (intent) => {
          preparedId = idHex(intent.channelId);
          console.log(`${label} channel prepared:`, preparedId);
        },
        onVerified: async () => { console.log(`${label} reply verified`); },
      }),
      new Promise((_, rej) => { timer.id = setTimeout(() => rej(new Error("session timeout")), SESSION_TIMEOUT_MS); }),
    ]);
    clearTimeout(timer.id);
    return { ok: true, result };
  } catch (e) {
    clearTimeout(timer.id);
    const msg = String(e?.message || e).slice(0, 300);
    console.log(`${label} session failed:`, msg);
    if (msg === "session timeout") stop(`open outcome unknown; session timed out${preparedId ? " (channel " + preparedId + ")" : " before a channel was prepared"}; not retrying. Check the explorer before running again.`);
    if (/outcome unknown/i.test(msg)) stop("open outcome unknown; not retrying. Keep the channel id printed above.");
    if (/recovery failed/i.test(msg)) {
      if (!preparedId) stop("open outcome unknown; on-chain recovery failed and no channel id was captured; run the recover workflow with the channel id from the log.");
      console.log("the SDK could not refund the escrow; trying our own refund on a fresh connection...");
      const r = await selfRecover(pair, preparedId);
      if (r === "failed") stop(`open outcome unknown; on-chain recovery failed (channel ${preparedId}); escrow may still be locked. Run the recover workflow with this channel id before spending again.`);
      console.log("refund result:", r);
    }
    return { ok: false, msg };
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
  if (!g.json?.result) soft("RPC did not answer the genesis check; try again later (nothing was paid)");
  if (g.json.result !== GENESIS) stop("RPC block 0 does not match the Testnet genesis");

  let api = null;
  let escrow;
  if (ALL) {
    api = await freshApi(null);
    if (!api) soft("could not open a websocket to the RPC; try again later (nothing was paid)");
    const free0 = await freeOf(api, pair.address);
    const spendable = free0 > RESERVE ? free0 - RESERVE : 0n;
    console.log(`free FLOP: ${fmt(free0)}`);
    if (spendable < minSpend) soft(`not enough free FLOP to spend (need at least ${fmt(minSpend)} above the fee reserve)`);
    escrow = spendable;
    console.log(`all-in mode: escrow would be ${fmt(escrow)} FLOP`);
  } else {
    escrow = parseFlop(process.env.MAX_FLOP || "0.005");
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
    // 1) miners that recently settled payments on the explorer
    const rankedAll = (await pool(found, 6, rank)).filter(Boolean).filter((c) => c.minEscrow <= escrow);
    console.log("miners with recent settled payments on the explorer:", rankedAll.length);
    const ranked = [...rankedAll]
      .sort((a, b) => (Number(fresh(b)) - Number(fresh(a))) || (b.score - a.score))
      .slice(0, 30);
    const proven = (await pool(ranked, 4, proof)).filter(Boolean);
    const good = proven.filter(fresh);
    const rest = proven.filter((c) => !fresh(c));
    list = [...shuffle(good.slice(0, 12)), ...good.slice(12), ...rest];
    // 2) only when none of them is ready: look at the other candidates
    if (!list.length) {
      outside = true;
      console.log("no miner with a recent settled payment is ready; looking at other candidates");
      const seen = new Set(rankedAll.map((c) => c.miner + "|" + c.endpoint));
      const others = shuffle(found.filter((c) => !seen.has(c.miner + "|" + c.endpoint))).slice(0, 40);
      const po = (await pool(others, 4, proof)).filter(Boolean);
      list = po.map((c) => ({ ...c, paid: 0, bad: 0, ratio: 0, ageMin: 9999, minEscrow: 0n, score: 0 }));
    }
  }
  console.log(outside ? "source: other candidates (no recent settled payment)" : "source: miners with recent settled payments");
  console.log("miners ready with a working info-proof:", list.length);
  for (const c of list.slice(0, 8)) {
    console.log(`candidate ${c.miner.slice(0, 8)}... ${new URL(c.endpoint).hostname} model=${c.slug} paid6h=${c.paid} ok=${Number(c.ratio).toFixed(2)} lastPaid=${Math.round(c.ageMin)}m`);
  }
  if (!list.length) soft("no verified miner found right now; try again later");

  if (!SEND) {
    console.log("DRY RUN: nothing was paid.");
    if (api) await api.disconnect();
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

    // a miner with less than about 3 FLOP free cannot pay its evidence fees and never acknowledges
    let mfree = null;
    try { mfree = await freeOf(api, c.miner); } catch {}
    if (mfree !== null && mfree < MINER_FEE_MIN) {
      console.log(`skipping ${c.miner.slice(0, 8)}...: miner fee balance ${fmt(mfree)} FLOP is below 3`);
      continue;
    }
    if (!(await capacityOk(api, c.miner))) continue;

    tries++;
    console.log(`miner ${tries} of ${MAX_TRIES}: ${c.miner.slice(0, 8)}... at ${new URL(c.endpoint).hostname} (model ${c.slug})`);
    const free = await freeOf(api, pair.address);
    let esc = ALL ? (free > RESERVE ? free - RESERVE : 0n) : escrow;
    if (ALL) {
      if (esc < minSpend) soft("not enough free FLOP left to try another miner; will retry later");
    } else if (free < esc + RESERVE) {
      soft("not enough free FLOP for the escrow and fees");
    }

    // Probe: a tiny paid session first. A miner that does not answer costs about 0.02 FLOP,
    // not a big escrow locked for ten minutes.
    const probeAmt = c.minEscrow > PROBE_MIN ? c.minEscrow : PROBE_MIN;
    if (PROBE && probeAmt <= PROBE_MAX && esc > probeAmt * 20n) {
      console.log(`probing with ${fmt(probeAmt)} FLOP first`);
      const p = await runOne(api, pair, c, probeAmt, "probe");
      if (!p.ok) { await sleep(5000); continue; }
      console.log("PROBE OK: this miner acknowledged and settled a small session");
      api = await freshApi(api);
      if (!api) { console.log("no websocket after the probe; trying again next run"); continue; }
      const free2 = await freeOf(api, pair.address);
      if (ALL) {
        esc = free2 > RESERVE ? free2 - RESERVE : 0n;
        if (esc < minSpend) soft("not enough free FLOP left after the probe; will retry later");
      }
    }

    console.log(`paying ${c.miner.slice(0, 8)}... escrow ${fmt(esc)} FLOP`);
    const m = await runOne(api, pair, c, esc, "main");
    if (m.ok) {
      console.log("SPEND OK");
      console.log("miner:", c.miner);
      console.log("spent FLOP:", fmt(esc));
      console.log("channel:", idHex(m.result.channelId));
      console.log("settleTx:", String(m.result.settleTx || ""));
      console.log("reply:", String(m.result.reply || "").slice(0, 120).replace(/\s+/g, " "));
      try { await api.disconnect(); } catch {}
      process.exit(0);
    }
    await sleep(5000);
  }
  soft("no miner completed a paid session in this run; will try again");
}

main().catch((e) => stop(String(e && e.message ? e.message : e).slice(0, 300)));
