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

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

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

// Reads a JSON answer for the checks. A rate limit (HTTP 429), a server error or an answer that is not JSON
// is a temporary problem, not proof of a wrong network: wait (as the answer asks) and try again, up to 3 times.
// With soft = true a persistent temporary problem returns null instead of stopping.
async function checkJson(url, body, label, soft = false) {
  let last = null;
  for (let i = 0; i < 3; i++) {
    let r;
    try { r = await getJson(url, body); } catch (e) { r = { status: 0, json: null, text: String(e && e.message ? e.message : e) }; }
    last = r;
    const temporary = r.status === 0 || r.status === 429 || r.status >= 500 || !r.json;
    if (!temporary) return r;
    const wait = Math.min(Math.max(Number(r.json && r.json.retry_after) || 0, 30), 120) * (i + 1);
    console.log(`${label}: temporary problem (HTTP ${r.status}): ${String(r.text).slice(0, 120).replace(/\s+/g, " ")}`);
    if (i < 2) {
      console.log(`${label}: waiting ${wait}s before try ${i + 2} of 3`);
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
  const rpcAnswer = await checkJson(RPC, { jsonrpc: "2.0", id: 1, method: "chain_getBlockHash", params: [0] }, "RPC chain_getBlockHash", true);
  if (rpcAnswer) {
    const rpc = rpcAnswer.json;
    if (rpc.error) stop(`RPC answered with an error, not a block hash: ${JSON.stringify(rpc.error).slice(0, 200)}`);
    if (rpc.result !== GENESIS) stop(`RPC block 0 does not match the Testnet genesis (got ${String(rpc.result)})`);
    console.log("RPC genesis check passed");
  } else {
    console.log("RPC genesis check skipped (the RPC is rate limited); relying on the genesis the faucet reports");
  }
  const limits = (await checkJson(`${FAUCET}/limits`, null, "faucet /limits")).json;
  const ok = limits.network === "testnet" && limits.faucet?.status === "open"
    && limits.faucet?.agent?.claimPath === "/v1/testnet/agent-claims";
  if (!ok) stop("faucet /limits is not ready");
  const claimGenesis = limits.claimService && limits.claimService.genesisHash;
  if (claimGenesis && claimGenesis !== GENESIS) stop(`faucet /limits reports another genesis (${String(claimGenesis)}); this is not the Testnet this script expects`);

  // Wallet address (SS58 prefix 42) from the seed. The seed is never printed.
  const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromMnemonic(phrase);
  const address = pair.address;
  // The workflow sets NONCE once, so the same nonce is reused by every retry of one claim (a retry cannot become a second claim).
  const nonce = process.env.NONCE || String(Date.now());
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
  console.log("CLAIM OK");
}

main().catch((e) => stop(String(e && e.message ? e.message : e)));
