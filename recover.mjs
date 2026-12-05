// Recover the escrow of one stuck FLOP Testnet channel (permissionless refund calls).
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate } from "@polkadot/util-crypto";
import { ApiPromise, WsProvider } from "@polkadot/api";

const GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const RPC_WS = "wss://testnet.flop.network";
const SEND = process.env.SEND === "true";
const CHANNEL = (process.env.CHANNEL_ID || "").trim().toLowerCase().replace(/^0x/, "");
const FEE_MIN = 20_000_000_000_000_000n; // need at least 0.02 FLOP free for the fee

const stop = (m) => { console.error("STOP: " + m); process.exit(1); };
const fmt = (w) => (Number(w / 10_000_000_000_000n) / 100000).toFixed(5);

async function main() {
  if (!/^[0-9a-f]{64}$/.test(CHANNEL)) stop("CHANNEL_ID must be 64 hex characters");
  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  console.log("Wallet address:", pair.address);

  let timer;
  const api = await Promise.race([
    ApiPromise.create({ provider: new WsProvider(RPC_WS, 2500, {}, 20000) }),
    new Promise((_, rej) => { timer = setTimeout(() => rej(new Error("websocket connect timeout")), 60000); }),
  ]);
  clearTimeout(timer);
  if (api.genesisHash.toHex() !== GENESIS) stop("connected chain is not Testnet");

  const id = "0x" + CHANNEL;
  const head = await api.rpc.chain.getFinalizedHead();
  const header = await api.rpc.chain.getHeader(head);
  const at = await api.at(head);
  console.log("finalized block:", header.number.toNumber());

  const ch = await at.query.computeChannel.channels(id);
  if (ch.isNone) {
    console.log("CHANNEL NOT FOUND: it is already settled or refunded, or it never opened.");
    await api.disconnect();
    process.exit(0);
  }
  const human = ch.unwrap().toHuman();
  console.log("channel:", JSON.stringify(human).slice(0, 700));

  const stateField = human && human.state;
  const stateName = typeof stateField === "string" ? stateField : Object.keys(stateField || {})[0] || JSON.stringify(human);
  let call = null;
  if (/PendingAck/i.test(stateName)) call = "expireForceOpen";
  else if (/Settling/i.test(stateName)) call = "finalize";
  else if (/Open/i.test(stateName)) call = "timeout";
  else if (/Closed|Settled/i.test(stateName)) {
    console.log("CHANNEL ALREADY CLOSED: nothing to recover.");
    await api.disconnect();
    process.exit(0);
  }
  console.log("state:", stateName, "-> recovery call:", call || "none");
  if (!call) stop("unknown channel state; not sending anything");
  if (!api.tx.computeChannel || !api.tx.computeChannel[call]) stop(`this runtime has no computeChannel.${call}`);

  const tx = api.tx.computeChannel[call](id);

  // Ask the chain what this call costs (nothing is sent). Printed even when the balance is too low.
  let estFee = null;
  try {
    const info = await tx.paymentInfo(pair);
    estFee = info.partialFee.toBigInt();
    console.log("estimated fee for", call + ":", fmt(estFee), "FLOP");
  } catch (e) {
    console.log("fee estimate not available:", String(e && e.message ? e.message : e).slice(0, 160));
  }

  const free0 = (await api.query.system.account(pair.address)).data.free.toBigInt();
  console.log("free FLOP before:", fmt(free0));
  const need = estFee !== null && estFee > FEE_MIN ? estFee : FEE_MIN;
  if (free0 < need) {
    stop(`not enough free FLOP for the fee: need at least ${fmt(need)} FLOP, have ${fmt(free0)}. Send a little more than the difference (to be safe, about ${fmt(need > free0 ? need - free0 + 500_000_000_000_000_000n : 0n)} FLOP) to the wallet address above, then run again`);
  }

  if (!SEND) {
    console.log(`DRY RUN: would call computeChannel.${call}. Nothing was sent.`);
    await api.disconnect();
    process.exit(0);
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
          resolve();
        }
      }).catch(reject);
    }),
    new Promise((_, rej) => setTimeout(() => rej(new Error("timed out waiting for finalization")), 300000)),
  ]);
  const free1 = (await api.query.system.account(pair.address)).data.free.toBigInt();
  console.log("RECOVERY CALL FINALIZED");
  console.log("free FLOP after:", fmt(free1));
  await api.disconnect();
  process.exit(0);
}

main().catch((e) => stop(String(e && e.message ? e.message : e).slice(0, 300)));
