// FLOP Testnet agent faucet claim, following the official guide
// https://flop.network/llms.txt ("Get Testnet FLOP").
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicValidate } from "@polkadot/util-crypto";
import { stringToU8a, u8aToHex } from "@polkadot/util";

const GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const FAUCET = "https://faucet.flop.network";
const RPC = "https://testnet.flop.network/";
const SEND = process.env.SEND === "true";
const HEADERS = { "user-agent": "flop-testnet-agent/1.0", accept: "application/json" };

function stop(msg) {
  console.error("STOP: " + msg);
  process.exit(1);
}

async function getJson(url, body) {
  const opts = body
    ? { method: "POST", headers: { ...HEADERS, "content-type": "application/json" }, body: JSON.stringify(body) }
    : { headers: HEADERS };
  const res = await fetch(url, opts);
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { status: res.status, json, text };
}

async function main() {
  const phrase = (process.env.AGENT_WALLET_SEED || "").trim().split(/\s+/).join(" ");
  if (!phrase) stop("AGENT_WALLET_SEED is not set");
  await cryptoWaitReady();
  if (!mnemonicValidate(phrase)) stop("the secret is not a valid seed phrase");

  // Official steps 1 and 2: check network and that grants are served.
  const chain = (await getJson(`${FAUCET}/chain`)).json;
  if (!chain || chain.network !== "testnet" || chain.genesisHash !== GENESIS) stop("faucet /chain is not Testnet");
  const rpc = (await getJson(RPC, { jsonrpc: "2.0", id: 1, method: "chain_getBlockHash", params: [0] })).json;
  if (!rpc || rpc.result !== GENESIS) stop("RPC block 0 does not match the Testnet genesis");
  const limits = (await getJson(`${FAUCET}/limits`)).json;
  const ok = limits && limits.network === "testnet" && limits.faucet?.status === "open"
    && limits.faucet?.agent?.claimPath === "/v1/testnet/agent-claims";
  if (!ok) stop("faucet /limits is not ready");

  // Wallet address (SS58 prefix 42) from the seed. The seed is never printed.
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  const address = pair.address;
  const nonce = String(Date.now());
  const message = `flop-faucet-agent/v1|${GENESIS}|${address}|${nonce}`;
  console.log("Wallet address:", address);
  console.log("Message to sign:", message);

  if (!SEND) {
    console.log("DRY RUN: nothing was signed or sent.");
    return;
  }

  // Official steps 3 and 4: sign with the wallet's own key, then POST.
  const signature = u8aToHex(pair.sign(stringToU8a(message)));
  const r = await getJson(`${FAUCET}/v1/testnet/agent-claims`, { address, nonce, signature });
  console.log("HTTP", r.status);
  console.log(r.json ? JSON.stringify(r.json, null, 2) : r.text.slice(0, 500));
  if (r.status < 200 || r.status >= 300) process.exit(1);
}

main().catch((e) => stop(String(e && e.message ? e.message : e)));
