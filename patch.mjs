// Sửa spend.mjs và multi.mjs ngay trong job (sau checkout). Không tìm thấy đúng chỗ thì dừng, chưa tiêu gì.
import { readFileSync, writeFileSync } from "node:fs";
function patch(file, edits) {
  let s = readFileSync(file, "utf8");
  for (const [find, repl] of edits) {
    if (s.split(find).length !== 2) { console.error(`PATCH STOP: ${file}: không khớp đúng 1 chỗ: ${find}`); process.exit(1); }
    s = s.replace(find, () => repl);
  }
  writeFileSync(file, s);
  console.log(`patched ${file}`);
}

const GAS_CHECK = `{
        // chỉ recover khi escrow lớn hơn phí gas; kiểm tra TRƯỚC khi chờ chain
        const tip = BigInt(Math.round(Number(process.env.TIP_FLOP || 0.06) * 1e6)) * 10n ** 12n;
        const gas = (await a.tx.computeChannel[call](id).paymentInfo(pair)).partialFee.toBigInt() + tip; // phí + tip
        const j = ch.unwrap().toJSON();
        const keys = Object.keys(j || {});
        const key = keys.find((k) => /^escrow/i.test(k)) || keys.find((k) => /escrow|locked|deposit/i.test(k));
        let held = null;
        try { if (key) held = BigInt(j[key]); } catch {}
        if (held === null || held <= gas) {
          console.log(held === null
            ? \`SKIP REFUND \${id}: cannot read the escrow (fields: \${keys.join(",")})\`
            : \`SKIP REFUND \${id}: escrow \${fmt(held)} FLOP is not above the gas \${fmt(gas)} FLOP\`);
          await a.disconnect();
          return "uneconomic";
        }
      }
      `;

patch("spend.mjs", [
  // kèm tip cho lệnh hoàn tiền (biến TIP_FLOP, mặc định 0.06)
  ["tx.signAndSend(pair, ({ status, dispatchError }) => {",
   "tx.signAndSend(pair, { tip: BigInt(Math.round(Number(process.env.TIP_FLOP || 0.06) * 1e6)) * 10n ** 12n }, ({ status, dispatchError }) => {"],
  ["if (deadline && bestNum <= deadline + 2) {", GAS_CHECK + "if (deadline && bestNum <= deadline + 2) {"],
  ["dropPending(p.cid);\n    if (r === \"failed\")", "dropPending(p.cid);\n    if (r === \"uneconomic\") continue;\n    if (r === \"failed\")"],
  ["if (r === \"failed\" || r === \"pending\") {", "if (r === \"uneconomic\") continue;\n        if (r === \"failed\" || r === \"pending\") {"],
  // chế độ nhiều lượt: bỏ miner hay bị hoàn tiền / quá hạn (dưới 80% phiên được trả, hoặc hơn 2 lỗi trong 10 phiên gần nhất)
  ["const out = list.slice(0, 30).map(",
   "const settles = list.filter((c) => Number(c.ratio || 0) >= 0.8 && (c.recent10Bad || 0) <= 2);\n    console.log(`settle filter: ${settles.length} of ${list.length} miner(s) kept`);\n    const out = (settles.length ? settles : list).slice(0, 600).map("],
]);

patch("multi.mjs", [
  ["status: debited > 0n ? \"cost\" : \"skip\"", "status: opens > 0 ? \"cost\" : \"skip\""],
  ["console.log(\"two sessions in a row cost money without a settled result: stopping this pass\");",
   "console.log(\"BOTH SESSIONS FAILED\");"],
  // miner bận: chờ 60 giây rồi thử lại NGAY TRONG lần chạy này (tối đa khoảng 10 lần), hết thì đóng channel để chốt các lượt đã verify
  ["if (kind === \"deadline\" && deadlineHits < 2) {",
   "if (/gpu_busy|bare open/i.test(msg) && done > 0 && tries <= 3) { console.log(`turn ${i + 1}: miner busy, waiting 60s`); await sleep(60000); continue; }\n        if (kind === \"deadline\" && deadlineHits < 2) {"],
  // SDK không nối lại được channel ở lần chạy mới: không resume nữa, channel cũ để hoàn tiền theo timeout
  ["const ckptAlive = (c) => !!c &&", "const ckptAlive = (c) => false && !!c &&"],
  // PREFER_MINERS: địa chỉ https của miner ruột, luôn thử trước (cách nhau bằng dấu cách hoặc dấu phẩy)
  ["const entries = targets.map((t) => ({ t, dead: false, fails: 0 })).sort((x, y) => speedOf(x.t) - speedOf(y.t));",
   `const prefer = AUTO && !resumeOnly ? [...new Set(String(env.PREFER_MINERS || "").split(/[\\s,]+/).map((u) => u.replace(/\\/+$/, "")).filter((u) => u.startsWith("https://")))] : [];
  const favs = prefer.map((u) => ({ endpoint: u, model: (targets.find((t) => hostOf(t.endpoint) === hostOf(u)) || {}).model || MODEL_ENV || "qwen/qwen3-14b", miner: "" }));
  const others = targets.filter((t) => !favs.some((f) => hostOf(f.endpoint) === hostOf(t.endpoint))).sort((x, y) => speedOf(x) - speedOf(y));
  const entries = [...favs, ...others].map((t) => ({ t, dead: false, fails: 0 }));`],
  // RPC chậm (finalized head cũ) là lỗi máy chủ blockchain: chờ 15 giây rồi thử lại, và không né miner vì lỗi này
  ["if (kind === \"deadline\" && deadlineHits < 2) {",
   "if (/finalized head is/i.test(msg) && tries <= 12) { console.log(`turn ${i + 1}: RPC is behind, waiting 15s`); if (done === 0) opens = 0; await sleep(15000); continue; }\n        if (kind === \"deadline\" && deadlineHits < 2) {"],
  ["if (!resuming && known.badUntil && known.badUntil > Date.now())", "if (!resuming && known.badUntil && known.badUntil > Date.now() && !/finalized head/i.test(known.badWhy || \"\"))"],
  // miner nhận việc mà không chốt channel: né 72 giờ
  ["badUntil: Date.now() + BAD_HOURS * 3600e3, badWhy: \"channel not settled\"", "badUntil: Date.now() + 72 * 3600e3, badWhy: \"channel not settled\""],
  // mất kết nối khi đang chờ hạn mức: chờ nối lại rồi kiểm tra tiếp, không bỏ qua
  ["const first = await session.rt.channel(lv.channelId);",
   "let first; for (let k = 0; ; k++) { try { first = await session.rt.channel(lv.channelId); break; } catch (e) { if (k >= 60) throw e; await sleep(10000); } }"],
  ["const r = await session.rt.channel(lv.channelId);",
   "let r; try { r = await session.rt.channel(lv.channelId); } catch (e) { await sleep(10000); continue; }"],
  // đóng channel thất bại vì mất kết nối: nối lại rồi đóng lại
  ["rep = await guard(session.close());",
   "for (let k = 0; ; k++) { try { await waitConnected(api, 120000); rep = await guard(session.close()); break; } catch (e) { if (k >= 40 || (k >= 5 && classify(e && e.message ? e.message : e) !== \"connectivity\")) throw e; console.log(\"close failed, trying again in 20s\"); await sleep(20000); } }"],
  // bỏ RPC OnFinality (chặn "Too Many Requests"), và coi lỗi đó là lỗi kết nối để thử lại
  ["wss://testnet.flop.network,wss://flop-testnet.api.onfinality.io/public-ws,wss://flop-testnet-rpc.publicnode.com", "wss://flop-testnet-rpc.publicnode.com,wss://flop-testnet-rpc.rubynodes.io,wss://flop-test.corenodehq.xyz,wss://flop.rpc.testnet.cumulo.me,wss://testnet.flop.network"],
  ["429)\\b|fetch failed", "429)\\b|Too Many Requests|fetch failed"],
  // không tạm dừng nữa: nối lại rồi đóng channel để chốt các lượt đã verify
  ["const guard = (p) => Promise.race(", "const guard = (p) => live.settling ? p : Promise.race("],
  ["if (live.gaveUp && done > 0 && done < TURNS) return pause(live.why || stopWhy);",
   "if (live.gaveUp && done > 0) { console.log(\"no more turns: reconnecting, then settling the verified ones\"); live.settling = true; live.gaveUp = false; live.outageSince = null; await waitConnected(api, 600000); }"],
  // RPC chậm thì channel chưa hề mở: không tính là phiên tốn tiền (không gây BOTH SESSIONS FAILED)
  ["status: opens > 0 ? \"cost\" : \"skip\"", "status: opens > 0 && !/finalized head is/i.test(stopWhy) ? \"cost\" : \"skip\""],
  // thử từng RPC trước khi dùng: đúng mạng Testnet, trả lời trong 6 giây, không trễ quá 6 block so với máy mới nhất
  ["async function connectApi() {", `async function probeRpc(url) {
  return new Promise((res) => {
    let ws, head = null, done = false;
    const end = (n) => { if (done) return; done = true; clearTimeout(t); try { ws.close(); } catch {} res({ url, n }); };
    const t = setTimeout(() => end(null), 6000);
    const ask = (id, method, params = []) => ws.send(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
    try { ws = new WebSocket(url); } catch { return end(null); }
    ws.onopen = () => ask(1, "chain_getBlockHash", [0]);
    ws.onerror = () => end(null);
    ws.onclose = () => end(null);
    ws.onmessage = (ev) => {
      try {
        const m = JSON.parse(String(ev.data));
        if (m.id === 1) { if (m.result !== "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800") return end(null); ask(2, "chain_getFinalizedHead"); }
        else if (m.id === 2) ask(3, "chain_getHeader", [m.result]);
        else if (m.id === 3) end(Number(m.result.number));
      } catch { end(null); }
    };
  });
}
async function pickRpcs() {
  if (typeof WebSocket !== "function") return;
  const r = await Promise.all(RPC_LIST.map(probeRpc));
  const max = Math.max(0, ...r.map((x) => x.n || 0));
  for (const x of r) console.log("RPC " + hostOf(x.url) + ": " + (x.n === null ? "no good answer" : (max - x.n) + " block(s) behind"));
  const good = r.filter((x) => x.n !== null && max - x.n <= 6).map((x) => x.url);
  if (good.length) RPC_LIST.splice(0, RPC_LIST.length, ...good);
}
async function connectApi() {
  await pickRpcs();`],
  // MIN_OFFER_FLOP: bỏ qua miner có escrow tối thiểu thấp hơn mức này
  ["if (!resuming && offer && offer.maxTurns > 0 && offer.maxTurns < TURNS) {",
   "if (!resuming && offer && num(env.MIN_OFFER_FLOP, 0) > 0 && offer.minEscrow < flopToPlanck(num(env.MIN_OFFER_FLOP, 0))) return skip(`its minimum escrow ${fmtFlop(offer.minEscrow)} FLOP is below MIN_OFFER_FLOP`);\n  if (!resuming && offer && offer.maxTurns > 0 && offer.maxTurns < TURNS) {"],
  // trước khi mở: chỉ mở khi block đã xác nhận (finalized) theo kịp block mới nhất; chưa mất phí
  ["if (/open/i.test(String(kind))) {",
   "if (/open/i.test(String(kind))) {\n        for (let k = 0; ; k++) {\n          const best = (await api.rpc.chain.getHeader()).number.toNumber();\n          const fin = (await api.rpc.chain.getHeader(await api.rpc.chain.getFinalizedHead())).number.toNumber();\n          console.log(`finality gap: ${best - fin} block(s)`);\n          if (best - fin <= 6) break;\n          if (k >= 30) throw new Error(\"the finalized head is lagging; not opening now\");\n          await sleep(10000);\n        }"],
  // block đang đầy: kèm tip cho giao dịch computeChannel (mặc định 0.06 FLOP, đổi bằng biến TIP_FLOP, 0 = tắt)
  ["const api = await connectApi();",
   "const api = await connectApi();\n  {\n    const tipF = env.TIP_FLOP ? Number(env.TIP_FLOP) : 0.06;\n    const proto = Object.getPrototypeOf(api.tx.system.remark(\"0x\"));\n    const orig = proto.signAsync;\n    if (tipF > 0 && tipF <= 0.5 && typeof orig === \"function\") {\n      proto.signAsync = async function (acc, opts) {\n        if (this.method && this.method.method === \"openChannelWithProfiledOffer\") await checkOfferNonce(api, this);\n        if (this.method && this.method.section === \"computeChannel\") {\n          console.log(`tip ${tipF} FLOP added to computeChannel.${this.method.method}`);\n          opts = { ...(opts || {}), tip: flopToPlanck(tipF) };\n        }\n        return orig.call(this, acc, opts);\n      };\n      console.log(\"tip hook ready\");\n    } else console.log(\"tip hook NOT installed\");\n  }"],
  // kiểm tra offer đã bị dùng chưa NGAY TRƯỚC KHI KÝ (block mới nhất + hàng chờ); đã dùng thì dừng, chưa mất phí
  ["async function main() {", String.raw`function deepFind(o, re) {
  if (!o || typeof o !== "object") return undefined;
  for (const [k, v] of Object.entries(o)) if (re.test(k) && v !== null && typeof v !== "object") return v;
  for (const v of Object.values(o)) { const x = deepFind(v, re); if (x !== undefined) return x; }
  return undefined;
}
const offerKey = (ext) => { const j = ext.method.toHuman ? ext.method.toHuman().args : null; const k = ext.method.toJSON ? ext.method.toJSON().args : null; return { miner: deepFind(k, /^miner$/i) ?? deepFind(j, /^miner$/i), nonce: deepFind(k, /^(offer_?)?nonce$/i), args: k }; };
async function checkOfferNonce(api, ext) {
  let key, used = false, pending = false;
  try {
    key = offerKey(ext);
    if (key.miner === undefined || key.nonce === undefined) { console.log("offer check skipped: fields not found: " + jsonSafe(key.args).slice(0, 300)); return; }
    const v = await api.query.computeChannel.usedOfferNonces(key.miner, key.nonce);
    used = v.isSome !== undefined ? v.isSome : v.toJSON() === true;
  } catch (e) { console.log("offer check skipped: " + short(e && e.message ? e.message : e, 160)); return; }
  try {
    for (const p of await api.rpc.author.pendingExtrinsics()) {
      if (p.method.method !== "openChannelWithProfiledOffer") continue;
      const o = offerKey(p);
      if (String(o.miner) === String(key.miner) && String(o.nonce) === String(key.nonce)) pending = true;
    }
  } catch {}
  console.log("offer check: nonce " + (used ? "ALREADY USED" : pending ? "ALREADY IN THE QUEUE" : "free"));
  if (used || pending) throw new Error("offer nonce already taken; nothing sent");
  const expiry = Number(String(deepFind(key.args, /^expiry$/i) ?? "").replace(/,/g, ""));
  if (expiry > 0) {
    const left = expiry - (await api.rpc.chain.getHeader()).number.toNumber();
    const need = Number(process.env.MIN_OFFER_BLOCKS || 60);
    console.log("offer expires in " + left + " blocks (need " + need + ")");
    if (left < need) throw new Error("offer expires too soon; nothing sent");
  }
}
async function main() {`],
  ["!/finalized head is/i.test(stopWhy)", "!/finalized head is|nothing sent/i.test(stopWhy)"],
  // miner khoá chữ ký (fenced) khi đã có lượt verify: không thử lại, đóng ngay lúc channel còn sống
  ["if (kind === \"connectivity\") {",
   "if (/fenced|gpu_busy/i.test(msg) && done > 0) { stopWhy = \"miner busy or fenced\"; console.log(`turn ${i + 1}: miner busy or fenced, closing now to settle ${done} turn(s)`); break; }\n        if (kind === \"connectivity\") {"],
  // sau khi đóng mà chưa settled: chỉ theo dõi thêm tối đa 10 phút, không chờ hết window
  ["settled = await waitSettled(api, lastChannel, live);", "settled = await Promise.race([waitSettled(api, lastChannel, live), sleep(600000).then(() => false)]);"],
  // không in lại các channel đã đóng, chỉ in channel còn kẹt
  ["noteChannel(cid);", "if (/closed|settled/i.test(String(c.state || \"\"))) continue;\n      noteChannel(cid);"],
  // nhớ các channel kẹt từ trước, để không tính vào phiên này
  ["report(\"journal on start\", r0);", "session.__old = new Set((r0.channels || []).map((c) => String(c.channel || c.channelId || c.id))); report(\"journal on start\", r0);"],
  // chỉ tính là phiên tốn tiền khi có channel MỚI bị kẹt (chưa đóng)
  ["status: opens > 0 && !/finalized head is|nothing sent/i.test(stopWhy) ? \"cost\" : \"skip\"",
   "status: /computeChannel\\./.test(stopWhy) || (closeFailed && lastChannel) || ((rep && rep.channels) || []).some((c) => !/closed|settled/i.test(String(c.state || \"\")) && !(session.__old && session.__old.has(String(c.channel || c.channelId || c.id)))) ? \"cost\" : \"skip\""],
  // PARALLEL=1: khi phiên đầu bắt đầu chờ chốt, mở thêm MỘT phiên thứ hai (miner khác, sổ ghi riêng)
  ["import { homedir } from \"node:os\";", "import { homedir } from \"node:os\";\nimport { spawn } from \"node:child_process\";\nlet childDone = null;"],
  ["mkdirSync(\".flop-journal\", { recursive: true, mode: 0o700 });", "mkdirSync(env.JOURNAL_DIR || \".flop-journal\", { recursive: true, mode: 0o700 });"],
  ["new cc.FileSpendJournal(\".flop-journal\",", "new cc.FileSpendJournal(env.JOURNAL_DIR || \".flop-journal\","],
  ["async function attempt(ctx, t) {", "async function attempt(ctx, t) {\n  if (env.SKIP_HOST && hostOf(t.endpoint) === env.SKIP_HOST) return { status: \"skip\", transient: false };"],
  ["let ck = loadCkpt();", "let ck = env.CHILD ? null : loadCkpt();"],
  ["if (done > 0 && !live.gaveUp) await waitAllowance(session, sumGn, live);",
   "if (env.PARALLEL === \"1\" && !env.CHILD && !childDone && done > 0 && !live.gaveUp) {\n    console.log(\"PARALLEL: starting a second session while this one waits\");\n    const p = spawn(process.execPath, [\"multi.mjs\"], { stdio: \"inherit\", env: { ...env, CHILD: \"1\", JOURNAL_DIR: \".flop-journal-b\", SKIP_HOST: host } });\n    childDone = new Promise((r) => { p.on(\"exit\", r); p.on(\"error\", r); });\n  }\n  if (done > 0 && !live.gaveUp) await waitAllowance(session, sumGn, live);"],
  ["main().then(() => process.exit(0))", "main().then(async () => { await childDone; process.exit(0); })"],
  // thêm miner từ các danh sách cộng đồng (chỉ lấy địa chỉ; miner vẫn được kiểm tra bằng chính bằng chứng của nó)
  ["const prefer = AUTO && !resumeOnly", String.raw`if (AUTO && !resumeOnly) {
    const feeds = String(env.MINER_FEEDS || "https://flop-miner-doctor.vercel.app/api/v1/pick?limit=100 https://feed.chaindeai.org/api/pick?model=qwen/qwen3-14b https://flopmesh.com/miners.json https://flopmesh.com/live").split(/\s+/).filter(Boolean);
    const seen = new Set(targets.map((t) => hostOf(t.endpoint)));
    for (const url of feeds) {
      let added = 0;
      try {
        const j = await (await fetch(url, { signal: AbortSignal.timeout(20000) })).json();
        const walk = (o) => {
          if (!o || typeof o !== "object") return;
          const e = o.endpoint, m = String(o.model || (o.offer && o.offer.model) || "qwen/qwen3-14b");
          if (typeof e === "string" && e.startsWith("https://") && /14b/i.test(m) && !seen.has(hostOf(e))) { seen.add(hostOf(e)); targets.push({ endpoint: e.replace(/\/+$/, ""), model: m.toLowerCase(), miner: "" }); added++; }
          for (const v of Object.values(o)) walk(v);
        };
        walk(j);
        console.log("feed " + hostOf(url) + ": " + added + " new miner(s)");
      } catch (e) { console.log("feed " + hostOf(url) + " failed: " + short(e && e.message ? e.message : e, 100)); }
    }
  }
  const prefer = AUTO && !resumeOnly`],
  // ngừng theo dõi channel sau 10 phút (trước đây vòng lặp vẫn chạy ngầm và in lỗi WebSocket)
  ["const raw = await api.query.computeChannel.channels(channelId);", "live.watch0 = live.watch0 || Date.now(); if (Date.now() - live.watch0 > 600000) return false;\n      const raw = await api.query.computeChannel.channels(channelId);"],
  // số lượt tự chỉnh theo window của miner (AUTO_TURNS=0 để dùng MULTI_TURNS như cũ)
  ["const TURNS = Math.min(40,", "let TURNS = Math.min(40,"],
  ["if (!resuming && offer && offer.maxTurns > 0 && offer.maxTurns < TURNS) {",
   "if (!resuming && offer && env.AUTO_TURNS !== \"0\") {\n    const w = offer.maxDuration > 0 ? Math.min(offer.maxDuration, WINDOW_SEC) : WINDOW_SEC;\n    TURNS = w >= 5600 ? 16 : w >= 4800 ? 14 : w >= 3600 ? 12 : w >= 2400 ? 10 : w >= 1800 ? 8 : 6;\n    if (offer.maxTurns > 0) TURNS = Math.min(TURNS, offer.maxTurns);\n    console.log(`window ${w}s: ${TURNS} turns`);\n  }\n  if (!resuming && offer && offer.maxTurns > 0 && offer.maxTurns < TURNS) {"],
  // chốt an toàn: ngừng gửi khi thêm một lượt nữa sẽ vượt mức channel chốt kịp trong 80% window
  ["saveCkpt({ stamp, host,",
   "let full = false;\n    try {\n      const ch = (await session.rt.channel(lastChannel)).channel;\n      const cap = ch.snapshotCap < ch.currentCap ? ch.snapshotCap : ch.currentCap;\n      full = done < TURNS && cap > 0n && gn > 0n && (sumGn + gn + cap - 1n) / cap > (ch.maxDuration * 80n) / 100n;\n    } catch {}\n    if (full) { stopWhy = \"finish: window full\"; console.log(`stopping at ${done} turns: one more could not be settled inside the window`); break; }\n    saveCkpt({ stamp, host,"],
  // quét rộng: miner từng lỗi chỉ bị né 1 giờ thay vì 6 giờ
  ["const BAD_HOURS = 6;", "const BAD_HOURS = 1;"],
]);

// SDK chỉ chờ xác nhận 120 giây: nới lên 600 giây (không tìm thấy thì bỏ qua, không dừng job)
try {
  const dir = "node_modules/@flop-labs/sdk";
  console.log("SDK version: " + JSON.parse(readFileSync(dir + "/package.json", "utf8")).version);
  const f = dir + "/dist/watch-transaction.js";
  const src = readFileSync(f, "utf8");
  const n = (src.match(/\b(120_000|120000|12e4)\b/g) || []).length;
  if (n) writeFileSync(f, src.replace(/\b(120_000|120000|12e4)\b/g, "600000"));
  console.log(n ? `SDK wait raised to 600s (${n} place(s))` : "SDK wait NOT changed: 120s value not found");
} catch (e) { console.log("SDK wait NOT changed: " + e.message); }
// phiên 2 cùng ví, sổ và checkpoint riêng
patch("multi.mjs", [
  ['const CKPT_FILE = ".multi-checkpoint.json";',
   'const CKPT_FILE = env.CHILD ? ".multi-checkpoint-b.json" : ".multi-checkpoint.json";'],
  ['SKIP_HOST: host } });',
   'SKIP_HOST: host, HOME: process.cwd() + "/.flop-journal-b/home", MULTI_HUNT_SEC: "1800" } });'],
]);
patch("multi.mjs", [
  // 401 ngay sau khi mở: chờ rồi thử lại (tối đa 6 lần, mỗi lần cách 10 giây)
  ['if (kind === "deadline" && deadlineHits < 2) {',
   String.raw`if (/session\/info\D*401/.test(msg) && done === 0 && tries <= 6) { console.log("401 right after open, retry " + tries); await sleep(10000); continue; }
        if (kind === "deadline" && deadlineHits < 2) {`],
  // kiểm tra phí lại NGAY TRƯỚC khi mở, không chỉ lúc khởi động
  ["if (++opens > MAX_OPENS)",
   `const m = Number(BigInt((await api.query.transactionPayment.nextFeeMultiplier()).toString()) / 10n ** 15n) / 1000;
        if (m > MAX_MULT) throw new Error("fee multiplier is above the ceiling; nothing sent");
        if (++opens > MAX_OPENS)`],
]);
