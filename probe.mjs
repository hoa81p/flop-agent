// FLOP Testnet: probe miners (free: nothing is bought, no wallet, no SDK needed).
// For every host it asks the miner's signed offer (/session/offer) and info proof (/session/info-proof) and says whether the
// miner fits the multi-turn strategy: low enough minimum escrow, a long enough window, enough turns, ready, quick to answer.
//
// Environment:
//   HOSTS          hosts or URLs, separated by spaces, commas or new lines ("miner3.flopturnriver.dev" or "https://...")
//   MAX_ESCROW     highest minimum escrow in FLOP you accept            (default 3)
//   MIN_WINDOW     shortest window in seconds you accept                (default 3600)
//   TURNS          turns you want in one channel                        (default 8)
//   MAX_PROOF_MS   slowest accepted info-proof answer in milliseconds   (default 8000)
//   WATCH_MIN      keep probing every WATCH_GAP_SEC seconds (default 20) until a miner is OK, for at most this many minutes (default 0 = once)
//   PROBE_ALLOW_INSECURE=1  allow http/localhost (for local tests only)
import { randomBytes } from "node:crypto";
import { appendFileSync } from "node:fs";

const env = process.env;
const num = (v, d) => { const n = Number(v); return Number.isFinite(n) && n > 0 ? n : d; };
const MAX_ESCROW = num(env.MAX_ESCROW, 3);
const MIN_WINDOW = num(env.MIN_WINDOW, 3600);
const TURNS = Math.floor(num(env.TURNS, 8));
const MAX_PROOF_MS = num(env.MAX_PROOF_MS, 8000);
const INSECURE = env.PROBE_ALLOW_INSECURE === "1";
const short = (s, n = 120) => String(s).replace(/\s+/g, " ").slice(0, n);

// only public HTTPS hostnames (no IPs, no localhost, no credentials), like the spend agent
function origin(raw) {
  const t = String(raw).trim();
  if (!t) return null;
  let x;
  try { x = new URL(/^https?:\/\//i.test(t) ? t : "https://" + t); } catch { return null; }
  if (INSECURE) return x.origin;
  if (x.protocol !== "https:" || x.username || x.password) return null;
  const h = x.hostname.toLowerCase();
  if (!h.includes(".") || h.includes(":") || /^\d+\.\d+\.\d+\.\d+$/.test(h)) return null;
  if (/(^|\.)(localhost|local|internal|lan|home|corp)$/.test(h)) return null;
  return x.origin;
}

// the minimum escrow may come as a decimal number of FLOP or as a raw integer (1 FLOP = 1e18)
function toFlop(v) {
  const t = String(v).replace(/,/g, "").trim();
  if (t.includes(".")) return Number(t);
  try { return Number(BigInt(t) / 10n ** 12n) / 1e6; } catch { return NaN; }
}

async function post(url, body, ms) {
  const t0 = Date.now();
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json", accept: "application/json", "user-agent": "flop-testnet-agent/1.0" },
      body: JSON.stringify(body), redirect: "error", signal: AbortSignal.timeout(ms),
    });
    const text = await res.text();
    let json = null; try { json = JSON.parse(text.length > 600000 ? "null" : text); } catch {}
    return { status: res.status, json, text, ms: Date.now() - t0 };
  } catch (e) {
    return { status: 0, json: null, text: "", ms: Date.now() - t0, err: short(e && e.message ? e.message : e, 80) };
  }
}

async function probe(base) {
  const r = { base, host: new URL(base).hostname, verdict: "FAIL", why: [] };
  const [offerRes, proofRes] = await Promise.all([
    post(base + "/session/offer", {}, 10000),
    post(base + "/session/info-proof", { challenge: randomBytes(32).toString("hex") }, 10000),
  ]);

  // ---- the miner's own signed offer ----
  const j = offerRes.json;
  const o = j && ((j.offer && typeof j.offer === "object" ? j.offer : null) || (Array.isArray(j.data) && j.data[0] && j.data[0].offer) || (j.minEscrow != null ? j : null));
  if (offerRes.status === 200 && o && o.minEscrow != null) {
    r.minEscrow = toFlop(o.minEscrow);
    r.maxTurns = Number(o.maxTurns || 0);
    r.maxDuration = Number(o.maxDuration || o.maxDurationSeconds || 0);
  } else {
    const why = j && (j.error || j.reason || j.message);
    r.why.push(offerRes.status === 0 ? `offer: no answer (${offerRes.err})` : offerRes.status === 503 ? "offer: busy (HTTP 503), try again in a minute" : `offer: HTTP ${offerRes.status}${why ? " " + short(why, 50) : ""}`);
  }

  // ---- the signed info proof ----
  const pj = proofRes.json;
  const p = pj && (pj.proof || pj);
  const slug = p && p.model_identity && p.model_identity.requested_slug;
  r.proofMs = proofRes.ms;
  if (proofRes.status === 200 && typeof slug === "string" && slug) {
    r.model = slug;
    r.ready = pj.ready ?? p.ready;
    r.account = typeof p.account_id === "string" ? p.account_id : "";
  } else {
    r.why.push(proofRes.status === 0 ? `proof: no answer (${proofRes.err})` : `proof: HTTP ${proofRes.status}`);
  }

  // ---- the verdict against the strategy ----
  const bad = [];
  if (r.minEscrow === undefined || !Number.isFinite(r.minEscrow)) bad.push("no usable offer");
  else {
    if (r.minEscrow > MAX_ESCROW) bad.push(`minEscrow ${r.minEscrow} > ${MAX_ESCROW}`);
    if (r.maxDuration > 0 && r.maxDuration < MIN_WINDOW) bad.push(`window ${r.maxDuration}s < ${MIN_WINDOW}s`);
    if (r.maxTurns > 0 && r.maxTurns < TURNS) bad.push(`turns ${r.maxTurns} < ${TURNS}`);
  }
  if (!r.model) bad.push("no valid proof");
  if (r.ready === false) bad.push("not ready");
  if (r.model && r.proofMs > MAX_PROOF_MS) bad.push(`proof slow ${r.proofMs}ms`);
  r.why.push(...bad);
  const busy = offerRes.status === 503;
  r.verdict = bad.length === 0 && r.why.length === 0 ? "OK" : busy && bad.length === 1 ? "BUSY" : "FAIL";
  return r;
}

async function pool(items, n, fn) {
  const out = []; let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => { while (i < items.length) { const k = i++; out[k] = await fn(items[k]); } }));
  return out;
}

const raw = String(env.HOSTS || "").split(/[\s,;]+/).filter(Boolean);
const bases = [...new Set(raw.map(origin).filter(Boolean))];
const rejected = raw.filter((x) => !origin(x));
if (!bases.length) { console.error("PROBE STOP: HOSTS has no valid public https host"); process.exit(1); }
if (rejected.length) console.log("ignored (not a public https host): " + rejected.join(" "));

console.log(`probing ${bases.length} miner(s); accepted: minEscrow <= ${MAX_ESCROW} FLOP, window >= ${MIN_WINDOW}s, turns >= ${TURNS}, proof <= ${MAX_PROOF_MS} ms`);
const WATCH_SEC = Math.floor(num(env.WATCH_MIN, 0) * 60);
const WATCH_GAP_MS = Math.floor(num(env.WATCH_GAP_SEC, 20) * 1000);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const tWatch = Date.now();
let results, round = 0;
for (;;) {
  round++;
  results = await pool(bases, 6, probe);
  if (!WATCH_SEC || results.some((r) => r.verdict === "OK") || Date.now() - tWatch > WATCH_SEC * 1000) break;
  console.log(`round ${round}: ${results.filter((r) => r.verdict === "BUSY").length} busy, none fits yet; trying again in ${Math.round(WATCH_GAP_MS / 1000)}s`);
  await sleep(WATCH_GAP_MS);
}
if (round > 1) console.log(`(${round} rounds, ${Math.round((Date.now() - tWatch) / 1000)}s)`);
const rank = { OK: 0, BUSY: 1, FAIL: 2 };
results.sort((a, b) => rank[a.verdict] - rank[b.verdict] || (a.minEscrow ?? 1e9) - (b.minEscrow ?? 1e9));

const cell = (v, f = (x) => x) => (v === undefined || v === null || Number.isNaN(v) ? "-" : f(v));
const lines = [];
lines.push("| verdict | host | model | minEscrow FLOP | window s | turns | proof ms | notes |");
lines.push("|---|---|---|---|---|---|---|---|");
for (const r of results) {
  lines.push(`| ${r.verdict} | ${r.host} | ${cell(r.model)} | ${cell(r.minEscrow)} | ${cell(r.maxDuration)} | ${cell(r.maxTurns)} | ${cell(r.proofMs)} | ${r.why.join("; ") || "fits the strategy"} |`);
}
console.log("\n" + lines.join("\n") + "\n");
for (const r of results) console.log(`PROBE ${r.verdict} ${r.base} model=${r.model || "-"} minEscrow=${cell(r.minEscrow)} window=${cell(r.maxDuration)} turns=${cell(r.maxTurns)} proofMs=${cell(r.proofMs)}`);
const good = results.filter((r) => r.verdict === "OK");
console.log(good.length ? `\nBEST: ${good[0].base}  (paste it in the endpoint field of multi.yml)` : "\nNo miner fits right now. BUSY ones are worth trying again in a minute.");
console.log("note: the unit of the window is assumed to be seconds; compare the 'window' column with a miner you know before relying on it.");
try { if (env.GITHUB_STEP_SUMMARY) appendFileSync(env.GITHUB_STEP_SUMMARY, "## Miner probe\n\n" + lines.join("\n") + "\n\n" + (good.length ? `**Best:** \`${good[0].base}\`\n` : "No miner fits right now.\n")); } catch {}
