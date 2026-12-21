// FLOP Testnet: recover (refund) one payment channel that is still open or stuck.
//
// Input (environment):
//   AGENT_WALLET_SEED  the wallet that opened the channel (an Actions secret)
//   CHANNEL            the channel id, 0x followed by 64 hex characters
//   SEND               "true" = send the refund call, anything else = only read and report
//   RPC_URLS           optional, comma separated websocket endpoints (default: the public Testnet RPC and a backup)
//
// What it does:
//   - reads the channel from finalized storage and prints it
//   - Closed or gone: nothing to do
//   - PendingAck: waits for the acknowledgement deadline, then calls expireForceOpen
//   - Open: waits for the channel's end (opened block + maxDuration), then calls timeout
//   - Settling: calls finalize
//   - refuses to touch a channel that belongs to another wallet
//   - checks that the wallet can pay the network fee before it sends anything
//
// Output lines the workflow looks for (exit code 0 for these):
//   RECOVERED: ...            the refund call finalized
//   CHANNEL ALREADY CLOSED    nothing left to do
//   CHANNEL NOT FOUND         no such channel in finalized storage
// Anything else ends with "STOP: ..." and exit code 1.
import { ApiPromise, WsProvider } from "@polkadot/api";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate } from "@polkadot/util-crypto";

const GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const RPC_LIST = String(process.env.RPC_URLS || "wss://testnet.flop.network,wss://flop-testnet.api.onfinality.io/public-ws,wss://flop-testnet-rpc.publicnode.com")
  .split(",").map((x) => x.trim()).filter(Boolean);
let rpcIdx = 0;
const SEND = process.env.SEND === "true";
const MAX_ROUNDS = 6; // each round may wait up to 25 minutes for a deadline

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const num = (s) => Number(String(s ?? "").replace(/,/g, ""));
const fmt = (w) => (Number(w / 10_000_000_000_000n) / 100000).toFixed(5);
const stop = (m) => { console.error("STOP: " + m); process.exit(1); };

async function connect() {
  const url = RPC_LIST[rpcIdx % RPC_LIST.length];
  const provider = new WsProvider(url, 2500, {}, 20000);
  let timer;
  try {
    return await Promise.race([
      ApiPromise.create({ provider }),
      new Promise((_, rej) => { timer = setTimeout(() => rej(new Error("websocket connect timeout")), 60000); }),
    ]);
  } catch (e) {
    try { await provider.disconnect(); } catch {}
    throw e;
  } finally {
    clearTimeout(timer);
  }
}

// A fresh connection, retried a few times (the public RPC is sometimes busy). A failed attempt moves on to the next endpoint.
async function freshApi(old) {
  try { if (old) await old.disconnect(); } catch {}
  let last = "";
  for (let k = 0; k < 5; k++) {
    try {
      const a = await connect();
      if (a.genesisHash.toHex() !== GENESIS) { await a.disconnect(); stop("connected chain is not the Testnet this script expects"); }
      return a;
    } catch (e) {
      last = String(e && e.message ? e.message : e).slice(0, 120);
      console.log("connect failed:", last);
      if (RPC_LIST.length > 1) { rpcIdx++; console.log(`trying ${RPC_LIST[rpcIdx % RPC_LIST.length]} next`); }
      await sleep(10000);
    }
  }
  stop("the RPC does not answer right now (" + last + "); try again in a few minutes");
}

// Average seconds per block over the last blocks (the chain's block time moves between about 1.3 and 2.5 seconds).
async function blockSecs(api, finalized) {
  try {
    const back = Math.min(60, finalized - 1);
    if (back < 5) return 2.5;
    const h1 = await api.rpc.chain.getBlockHash(finalized);
    const h0 = await api.rpc.chain.getBlockHash(finalized - back);
    const t1 = (await (await api.at(h1)).query.timestamp.now()).toNumber();
    const t0 = (await (await api.at(h0)).query.timestamp.now()).toNumber();
    const s = (t1 - t0) / 1000 / back;
    return s > 0.2 && s < 20 ? s : 2.5;
  } catch {
    return 2.5;
  }
}

function stateName(human) {
  const sf = human && human.state;
  return { sf, name: typeof sf === "string" ? sf : Object.keys(sf || {})[0] || "unknown" };
}

async function main() {
  const channel = String(process.env.CHANNEL || "").trim();
  if (!/^0x[0-9a-fA-F]{64}$/.test(channel)) stop("CHANNEL must be 0x followed by 64 hex characters (copy it from the log or from flopscan)");
  const id = channel.toLowerCase();

  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  console.log("Wallet address:", pair.address);
  console.log("Channel:", id);
  console.log("Mode:", SEND ? "will send the refund call when the channel allows it" : "read only (SEND is not true)");

  let api = null;
  let printed = false;
  for (let round = 1; round <= MAX_ROUNDS; round++) {
    api = await freshApi(api);
    const head = await api.rpc.chain.getFinalizedHead();
    const finalized = (await api.rpc.chain.getHeader(head)).number.toNumber();
    console.log(`finalized block: ${finalized} (round ${round} of ${MAX_ROUNDS})`);
    const at = await api.at(head);
    const ch = await at.query.computeChannel.channels(id);

    if (ch.isNone) {
      console.log("CHANNEL NOT FOUND: no channel with this id exists in finalized storage, nothing to recover.");
      console.log("Check the id. A channel that was only prepared but never opened has no on-chain record.");
      await api.disconnect();
      return;
    }
    const human = ch.unwrap().toHuman();
    if (!printed) { console.log("channel:", JSON.stringify(human)); printed = true; }
    const { sf, name } = stateName(human);

    if (human.agent && human.agent !== pair.address) {
      await api.disconnect();
      stop(`this channel belongs to another wallet (${human.agent}); this wallet cannot recover it`);
    }
    if (/Closed|Settled/i.test(name)) {
      console.log("CHANNEL ALREADY CLOSED: nothing to recover.");
      await api.disconnect();
      return;
    }

    let call = null;
    let deadline = 0;
    if (/PendingAck/i.test(name)) { call = "expireForceOpen"; deadline = num(sf && sf.PendingAck && sf.PendingAck.ackDeadline); }
    else if (/Settling/i.test(name)) { call = "finalize"; }
    else if (/Open/i.test(name)) { call = "timeout"; deadline = num(human.openedAt) + num(human.sla && human.sla.maxDuration); }
    if (!call) { await api.disconnect(); stop(`unknown channel state "${name}"; nothing was sent`); }
    console.log(`state: ${name}; the refund call is ${call}${deadline ? `, allowed after block ${deadline}` : ""}`);

    if (deadline && finalized <= deadline) {
      const secs = await blockSecs(api, finalized);
      const needS = Math.ceil((deadline - finalized) * secs * 1.1) + 20;
      const waitS = Math.min(needS, 1500);
      if (!SEND) {
        console.log(`READ ONLY: it is too early to refund; about ${needS}s remain (about ${secs.toFixed(2)}s per block, ${deadline - finalized} blocks to go). Run again with SEND=true after that.`);
        await api.disconnect();
        return;
      }
      console.log(`too early: waiting ${waitS}s (about ${secs.toFixed(2)}s per block, ${deadline - finalized} blocks to go) for block ${deadline} before calling ${call}`);
      await api.disconnect();
      api = null;
      await sleep(waitS * 1000);
      continue;
    }

    if (!api.tx.computeChannel || !api.tx.computeChannel[call]) { await api.disconnect(); stop(`the runtime has no computeChannel.${call}`); }
    const tx = api.tx.computeChannel[call](id);
    const info = await tx.paymentInfo(pair);
    const fee = info.partialFee.toBigInt();
    const free = (await api.query.system.account(pair.address)).data.free.toBigInt();
    console.log(`network fee about ${fmt(fee)} FLOP; free balance ${fmt(free)} FLOP`);
    if (free < fee + fee / 4n) { await api.disconnect(); stop("not enough free FLOP to pay the fee for the refund call; add FLOP to the wallet first"); }
    if (!SEND) {
      console.log(`READ ONLY: the channel allows ${call} now. Run again with SEND=true to send it.`);
      await api.disconnect();
      return;
    }

    await Promise.race([
      new Promise((resolve, reject) => {
        tx.signAndSend(pair, ({ status, dispatchError }) => {
          if (dispatchError) {
            let msg = String(dispatchError);
            if (dispatchError.isModule) {
              const d = api.registry.findMetaError(dispatchError.asModule);
              msg = `${d.section}.${d.name}`;
            }
            reject(new Error(msg));
          } else if (status.isFinalized) {
            resolve(status.asFinalized.toHex());
          }
        }).catch(reject);
      }),
      new Promise((_, rej) => setTimeout(() => rej(new Error("finalization timeout (5 minutes)")), 300000)),
    ]).then((h) => console.log(`RECOVERED: ${call} finalized in block ${h}`))
      .catch(async (e) => {
        const m = String(e && e.message ? e.message : e);
        console.log("the refund call did not finalize:", m.slice(0, 200));
        try { await api.disconnect(); } catch {}
        stop("the refund call failed or its outcome is unknown; read the channel on flopscan before running again");
      });

    const after = (await api.query.system.account(pair.address)).data.free.toBigInt();
    console.log(`free balance now: ${fmt(after)} FLOP`);
    await api.disconnect();
    return;
  }
  try { if (api) await api.disconnect(); } catch {}
  stop("the channel was still not ready after all the rounds; run this workflow again later");
}

main().then(() => process.exit(0)).catch((e) => stop(String(e && e.message ? e.message : e)));
