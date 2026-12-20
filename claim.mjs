// FLOP Testnet agent faucet claim, following the official guide
// https://flop.network/llms.txt ("Get Testnet FLOP").
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate } from "@polkadot/util-crypto";
import { stringToU8a, u8aToHex } from "@polkadot/util";
import { readFileSync, writeFileSync } from "node:fs";

const GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const FAUCET = "https://faucet.flop.network";
const RPC = "https://testnet.flop.network/";
const SEND = process.env.SEND === "true";
const HEADERS = { "user-agent": "flop-testnet-agent/1.0", accept: "application/json" };

// ---- Claim memory: what was claimed in the last 24 hours, and when the faucet allows the next claim ----
const MEMORY_FILE = ".claim-memory.json";
const DAY_LIMIT = Number(process.env.CLAIM_DAY_LIMIT || 1000); // FLOP per rolling 24 hours; at this total the agent rests
const DAY_MS = 24 * 3600 * 1000;

function loadMemory(now = Date.now()) {
  try {
    const m = JSON.parse(readFileSync(MEMORY_FILE, "utf8"));
    const claims = Array.isArray(m.claims) ? m.claims.filter((c) => now - Number(c.t) < DAY_MS && Number(c.flop) > 0) : [];
    const pending = m.pending && m.pending.nonce && now - Number(m.pending.t) < 12 * 3600 * 1000 ? { nonce: String(m.pending.nonce), t: Number(m.pending.t) } : undefined;
    return { resumeAt: Number(m.resumeAt) || 0, reason: String(m.reason || ""), claims, pending };
  } catch {
    return { resumeAt: 0, reason: "", claims: [] };
  }
}
function saveMemory(m) {
  try { writeFileSync(MEMORY_FILE, JSON.stringify(m)); } catch {}
}

// The amount of a successful claim, read from whichever field of the answer holds it (the format is not published).
function grantedFlop(o, depth = 0) {
  if (!o || typeof o !== "object" || depth > 3) return null;
  for (const [k, v] of Object.entries(o)) {
    if (!/flop|amount/i.test(k) || /fee|cap|limit|remain|balance|retry|nonce|min|max/i.test(k)) continue;
    if ((typeof v === "number" || typeof v === "string") && /^\d+(\.\d+)?$/.test(String(v))) {
      let n = Number(v);
      if (n > 1e12) n /= 1e18; // an amount in the smallest unit
      if (n > 0 && n <= 1e6) return { flop: n, field: k };
    }
  }
  for (const v of Object.values(o)) {
    const x = grantedFlop(v, depth + 1);
    if (x) return x;
  }
  return null;
}

// After a successful claim: add it to the 24-hour list and rest when the total reaches the daily limit.
function recordSuccess(memory, answer, now = Date.now()) {
  const g = grantedFlop(answer);
  if (!g) {
    return { memory: { ...memory, resumeAt: 0 }, note: "the answer has no amount field, so the daily total is not counted; the faucet's own limit still applies" };
  }
  const claims = [...memory.claims, { t: now, flop: g.flop }];
  const total = claims.reduce((a, c) => a + c.flop, 0);
  let resumeAt = 0;
  let reason = "";
  if (total >= DAY_LIMIT) {
    let sum = total;
    for (const c of [...claims].sort((a, b) => a.t - b.t)) {
      sum -= c.flop;
      resumeAt = c.t + DAY_MS;
      if (sum < DAY_LIMIT) break;
    }
    reason = `claimed ${total.toFixed(2)} FLOP in 24 hours, daily limit ${DAY_LIMIT} FLOP`;
  }
  return { memory: { resumeAt, reason, claims }, note: `claimed ${g.flop} FLOP (field ${g.field}); ${total.toFixed(2)} FLOP in the last 24 hours of ${DAY_LIMIT}` };
}

// After a refusal: remember the wait the faucet names when it is long (a daily cap), so no further request is sent before then.
function recordRefusal(memory, answer, now = Date.now()) {
  const a = answer || {};
  const d = a.details || {};
  let until = 0;
  const reason = String(a.reason || a.error || "");
  const t1 = Date.parse(d.nextEligibleAt || "");
  const t2 = Date.parse(d.nextFreeAt || "");
  if (!Number.isNaN(t1)) until = Math.max(until, t1);
  if (!Number.isNaN(t2)) until = Math.max(until, t2);
  const ra = Number(a.retryAfterSeconds);
  if (ra > 0) until = Math.max(until, now + ra * 1000);
  const long = /daily_cap/i.test(reason) || (until - now) >= 10 * 60 * 1000;
  if (long && until > now) return { ...memory, resumeAt: until, reason: `the faucet said to wait (${reason || "refusal"})` };
  return memory;
}

// "Claim capacity full" (HTTP 503, faucet_busy, retry_later): the attempt was not forwarded, so the same request is sent again
// after the wait the faucet names, as its guide says. Only this POST is repeated, not the checks before it.
const isBusy = (r) =>
  (r.status === 503 || r.status === 429) && r.json &&
  (r.json.reason === "faucet_busy" || r.json.action === "retry_later") && !/daily_cap/i.test(String(r.json.reason || ""));

async function sendWithBusyRetry(post, budgetMs, sleepFn, log, rnd = Math.random) {
  const end = Date.now() + budgetMs;
  let r = await post();
  let n = 0;
  while (isBusy(r) && Date.now() < end) {
    const wait = Math.min(Math.max(Number(r.json.retryAfterSeconds) || 20, 5), 120) + Math.floor(rnd() * 5);
    n++;
    log(`BUSY: the faucet answered ${r.json.reason || "busy"}; waiting ${wait}s, then the same request is sent again (try ${n + 1})`);
    await sleepFn(wait * 1000);
    r = await post();
  }
  if (isBusy(r)) log("CLAIM BUSY BUDGET SPENT: the faucet stayed busy; the next run will try again");
  return r;
}

// The asynchronous lane: a 202 answer reserves the grant and names a receipt. Ask the status endpoint until the transfer is final
// (200 included or finalized, 502 transfer_failed). Returns { done: true, r } or { done: false, r } when the budget ends first.
async function pollReceipt(fetchStatus, budgetMs, sleepFn, log) {
  const end = Date.now() + budgetMs;
  let n = 0;
  for (;;) {
    const r = await fetchStatus();
    n++;
    if (r.status === 200 || r.status === 502) return { done: true, r };
    if (r.status >= 400 && r.status < 500 && r.status !== 429) return { done: true, r }; // the receipt is not accepted: nothing to wait for
    if (Date.now() >= end) return { done: false, r };
    const w = Math.min(Math.max(Number(r.retryAfter) || Number(r.json && r.json.retryAfterSeconds) || 5, 2), 30);
    log(`WAITING: the transfer is not final yet (HTTP ${r.status}); asking again in ${w}s (check ${n})`);
    await sleepFn(w * 1000);
  }
}

function stop(msg) {
  console.error("STOP: " + msg);
  process.exit(1);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function getJson(url, body, extra = {}) {
  const opts = body
    ? { method: "POST", headers: { ...HEADERS, "content-type": "application/json", ...extra }, body: JSON.stringify(body) }
    : { headers: { ...HEADERS, ...extra } };
  const res = await fetch(url, opts);
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { status: res.status, json, text, retryAfter: res.headers.get("retry-after") };
}

// Reads a JSON answer for the checks. A rate limit (HTTP 429), a server error or an answer that is not JSON
// is a temporary problem, not proof of a wrong network: wait (as the answer asks) and try again, up to 3 times.
// With soft = true a persistent temporary problem returns null instead of stopping.
async function checkJson(url, body, label, soft = false, tries = 3) {
  let last = null;
  for (let i = 0; i < tries; i++) {
    let r;
    try { r = await getJson(url, body); } catch (e) { r = { status: 0, json: null, text: String(e && e.message ? e.message : e) }; }
    last = r;
    const temporary = r.status === 0 || r.status === 429 || r.status >= 500 || !r.json;
    if (!temporary) return r;
    const wait = Math.min(Math.max(Number(r.json && r.json.retry_after) || 0, 30), 120) * (i + 1);
    console.log(`${label}: temporary problem (HTTP ${r.status}): ${String(r.text).slice(0, 120).replace(/\s+/g, " ")}`);
    if (i < tries - 1) {
      console.log(`${label}: waiting ${wait}s before try ${i + 2} of ${tries}`);
      await sleep(wait * 1000);
    }
  }
  if (soft) {
    console.log(`${label} is temporarily unavailable (HTTP ${last.status}); this check is skipped`);
    return null;
  }
  stop(`${label} is temporarily unavailable (HTTP ${last.status}); this is not a network mismatch, the next run will try again`);
}

async function main() {
  // Resting: the daily limit was reached, or the faucet named a long wait. No request is sent until then.
  const memory0 = loadMemory();
  if (SEND && memory0.resumeAt > Date.now() && process.env.CLAIM_IGNORE_REST !== "true") {
    console.log(`CLAIM RESTING until ${new Date(memory0.resumeAt).toISOString()} (${memory0.reason}); no request was sent`);
    return;
  }

  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");

  // Official steps 1 and 2: check network and that grants are served.
  const chain = (await checkJson(`${FAUCET}/chain`, null, "faucet /chain")).json;
  if (chain.network !== "testnet" || chain.genesisHash !== GENESIS) {
    stop(`faucet /chain is not Testnet (network=${String(chain.network)}, genesis=${String(chain.genesisHash)})`);
  }
  // The public RPC is often overloaded ("Too many connections"). The faucet's own /chain and /limits already
  // report the genesis, so when the RPC cannot answer the check is skipped; a real mismatch still stops the claim.
  const rpcAnswer = await checkJson(RPC, { jsonrpc: "2.0", id: 1, method: "chain_getBlockHash", params: [0] }, "RPC chain_getBlockHash", true, 1);
  if (rpcAnswer) {
    const rpc = rpcAnswer.json;
    if (rpc.error) stop(`RPC answered with an error, not a block hash: ${JSON.stringify(rpc.error).slice(0, 200)}`);
    if (rpc.result !== GENESIS) stop(`RPC block 0 does not match the Testnet genesis (got ${String(rpc.result)})`);
    console.log("RPC genesis check passed");
  } else {
    console.log("RPC genesis check skipped (the RPC is rate limited); relying on the genesis the faucet reports");
  }
  const limits = (await checkJson(`${FAUCET}/limits`, null, "faucet /limits")).json;
  // "low_balance" is not a closed door: the faucet reports it while its wallet sits near the minimum, yet it keeps paying grants.
  // So it is tried once; the answer of the faucet decides. Any other status than open stops at once.
  // Set CLAIM_REQUIRE_OPEN=true to wait for "open" like before.
  const fstat = limits.faucet && limits.faucet.status;
  const strict = process.env.CLAIM_REQUIRE_OPEN === "true";
  const lowButTry = fstat === "low_balance" && !strict;
  if (limits.network === "testnet" && fstat && fstat !== "open") {
    if (lowButTry) {
      console.log(`NOTE: the faucet status is low_balance (balance ${String(limits.faucet.balanceFlop)} FLOP, minimum ${String(limits.faucet.minBalanceFlop)} FLOP), but it paid ${String(limits.faucet.dailyCap && limits.faucet.dailyCap.usedFlop)} FLOP in the last 24 hours; the claim is tried once`);
    } else {
      stop(`the faucet is not serving grants right now (status ${fstat}, balance ${String(limits.faucet.balanceFlop)} FLOP, minimum ${String(limits.faucet.minBalanceFlop)} FLOP); this is not a network problem, the next run will try again`);
    }
  }
  const ok = limits.network === "testnet" && (fstat === "open" || lowButTry)
    && limits.faucet?.agent?.claimPath === "/v1/testnet/agent-claims";
  if (!ok) stop("faucet /limits is not ready");
  const claimGenesis = limits.claimService && limits.claimService.genesisHash;
  if (claimGenesis && claimGenesis !== GENESIS) stop(`faucet /limits reports another genesis (${String(claimGenesis)}); this is not the Testnet this script expects`);

  // Wallet address (SS58 prefix 42) from the seed. The seed is never printed.
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  const address = pair.address;
  const nonce = String(Date.now());
  // A claim the faucet accepted earlier but whose end was not seen is repeated with the SAME nonce (it never pays twice).
  const nonceUsed = memory0.pending ? memory0.pending.nonce : nonce;
  if (memory0.pending) console.log(`NOTE: repeating the earlier accepted claim (same nonce ${nonceUsed}); it never pays twice`);
  const useAsync = chain && chain.asyncClaims === true && process.env.CLAIM_ASYNC !== "false";
  const message = `flop-faucet-agent/v1|${GENESIS}|${address}|${nonceUsed}`;
  console.log("Wallet address:", address);
  console.log("Message to sign:", message);

  if (!SEND) {
    console.log("DRY RUN: nothing was signed or sent.");
    return;
  }

  // Official steps 3 and 4: sign with the wallet's own key, then POST.
  const signature = u8aToHex(pair.sign(stringToU8a(message)));
  const sleepMs = (ms) => new Promise((res) => setTimeout(res, ms));
  let r = await sendWithBusyRetry(
    () => getJson(`${FAUCET}/v1/testnet/agent-claims`, { address, nonce: nonceUsed, signature, ...(useAsync ? { async: true } : {}) }),
    Number(process.env.CLAIM_BUSY_BUDGET_SEC || 420) * 1000,
    sleepMs,
    (m) => console.log(m),
  );
  if (useAsync && r.status === 202 && r.json && r.json.receipt) {
    const receipt = String(r.json.receipt);
    const mem1 = loadMemory();
    mem1.pending = { nonce: nonceUsed, t: Date.now() };
    saveMemory(mem1);
    console.log("CLAIM ACCEPTED: the faucet reserved the grant (receipt hidden); waiting for the transfer");
    const p = await pollReceipt(
      () => getJson(`${FAUCET}/v1/testnet/agent-claims/status`, null, { authorization: `Bearer ${receipt}` }),
      Number(process.env.CLAIM_POLL_SEC || 240) * 1000,
      sleepMs,
      (m) => console.log(m),
    );
    if (!p.done) {
      console.log("CLAIM PENDING: the transfer was not final in time. The same request is repeated by the next run (same nonce), never a new one.");
      process.exit(1);
    }
    r = p.r;
  }
  const shown = r.json ? JSON.stringify(r.json, (k, v) => (k === "receipt" ? "<hidden>" : v), 2) : r.text.slice(0, 500);
  console.log("HTTP", r.status);
  console.log(shown);
  if (r.status >= 200 && r.status < 300) {
    const out = recordSuccess(loadMemory(), r.json);
    saveMemory(out.memory);
    console.log("CLAIM MEMORY:", out.note);
    if (out.memory.resumeAt > Date.now()) console.log(`CLAIM RESTING until ${new Date(out.memory.resumeAt).toISOString()} (${out.memory.reason})`);
  } else {
    const m = recordRefusal(loadMemory(), r.json);
    if (r.status === 502) { m.pending = undefined; saveMemory(m); }
    if (m.resumeAt > Date.now()) {
      saveMemory(m);
      console.log(`CLAIM MEMORY: resting until ${new Date(m.resumeAt).toISOString()} (${m.reason})`);
    }
    process.exit(1);
  }
}

main().catch((e) => stop(String(e && e.message ? e.message : e)));
