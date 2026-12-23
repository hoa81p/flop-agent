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
        const gas = (await a.tx.computeChannel[call](id).paymentInfo(pair)).partialFee.toBigInt();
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
  ["if (deadline && bestNum <= deadline + 2) {", GAS_CHECK + "if (deadline && bestNum <= deadline + 2) {"],
  ["dropPending(p.cid);\n    if (r === \"failed\")", "dropPending(p.cid);\n    if (r === \"uneconomic\") continue;\n    if (r === \"failed\")"],
  ["if (r === \"failed\" || r === \"pending\") {", "if (r === \"uneconomic\") continue;\n        if (r === \"failed\" || r === \"pending\") {"],
  // chế độ nhiều lượt: bỏ miner hay bị hoàn tiền / quá hạn (dưới 80% phiên được trả, hoặc hơn 2 lỗi trong 10 phiên gần nhất)
  ["const out = list.slice(0, 30).map(",
   "const settles = list.filter((c) => Number(c.ratio || 0) >= 0.8 && (c.recent10Bad || 0) <= 2);\n    console.log(`settle filter: ${settles.length} of ${list.length} miner(s) kept`);\n    const out = (settles.length ? settles : list).slice(0, 30).map("],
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
   "if (/finalized head is/i.test(msg) && tries <= 12) { console.log(`turn ${i + 1}: RPC is behind, waiting 15s`); await sleep(15000); continue; }\n        if (kind === \"deadline\" && deadlineHits < 2) {"],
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
  ["wss://testnet.flop.network,wss://flop-testnet.api.onfinality.io/public-ws,wss://flop-testnet-rpc.publicnode.com", "wss://testnet.flop.network,wss://flop-testnet-rpc.publicnode.com,wss://flop-testnet-rpc.rubynodes.io,wss://flop-test.corenodehq.xyz,wss://flop.rpc.testnet.cumulo.me"],
  ["429)\\b|fetch failed", "429)\\b|Too Many Requests|fetch failed"],
  // không tạm dừng nữa: nối lại rồi đóng channel để chốt các lượt đã verify
  ["const guard = (p) => Promise.race(", "const guard = (p) => live.settling ? p : Promise.race("],
  ["if (live.gaveUp && done > 0 && done < TURNS) return pause(live.why || stopWhy);",
   "if (live.gaveUp && done > 0) { console.log(\"no more turns: reconnecting, then settling the verified ones\"); live.settling = true; live.gaveUp = false; live.outageSince = null; await waitConnected(api, 600000); }"],
]);
