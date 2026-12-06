#!/usr/bin/env python3
"""
BSC DEX arbitrage bot (PancakeSwap-v2-style routers). Starts and ends every trade in USDT.

Idea: buy a token on the router where it is cheapest, sell it on the router where it is dearest,
only when the profit after gas is above --min-profit-usd. Quotes come straight from the routers
(on-chain), so pool fees are already included.

TWO transactions are needed (buy, then sell), so this is NOT atomic. If the second one fails
(price moved), the bot sells the token back at the best price it can find and accepts the small
loss. Keep trade sizes small.

Modes
  dry   (default) quotes only, sends nothing, no key needed
  live  sends real transactions. Needs env BOT_PRIVATE_KEY, BOT_ADDRESS and LIVE_CONFIRM=YES

Safety: token allowlist (checked on-chain: symbol + decimals), router check (WETH() must be WBNB),
max trade size, slippage cap, gas-price cap, stop when USDT falls below --stop-below-usdt,
max trades per run. The private key is read only from the environment and never printed.

Setup: pip install web3
Run:   python bsc_bot.py --mode dry --trade-usdt 20
"""
import argparse
import os
import sys
import time

try:
    from web3 import Web3
except ImportError:  # lets the pure functions be tested without web3
    Web3 = None

RPCS = [
    "https://bsc-dataseed.binance.org",
    "https://bsc-dataseed1.defibit.io",
    "https://bsc-dataseed1.ninicoin.io",
    "https://bsc-rpc.publicnode.com",
]
USDT = "0x55d398326f99059fF775485246999027B3197955"
WBNB = "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c"
ROUTERS = {
    "pancake": "0x10ED43C718714eb63d5aA57B78B54704E256024E",
    "biswap": "0x3a6d8cA21D1CF76F653A67577FA0D27453350dD8",
    "apeswap": "0xcF0feBd3f17CEf5b47b0cD257aCf6025c5BFf3b7",
}
# symbol -> (address, decimals). Every entry is verified on-chain at start; mismatches are skipped.
TOKENS = {
    "CAKE": ("0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82", 18),
    "BTCB": ("0x7130d2A12B9BCbFAe4f2634d864A1Ee1Ce3Ead9c", 18),
    "ETH": ("0x2170Ed0880ac9A755fd29B2688956BD959F933F8", 18),
    "XRP": ("0x1D2F0da169ceB9fC7B3144628dB156f3F6c60dBE", 18),
    "ADA": ("0x3EE2200Efb3400fAbB9AacF31297cBdD1d435D47", 18),
    "DOGE": ("0xbA2aE424d960c26247Dd6c32edC70B295c744C43", 8),
    "LINK": ("0xF8A0BF9cF54Bb92F17374d9e9A321E6a111a51bD", 18),
    "LTC": ("0x4338665CBB7B2485A8855A139b75D5e34AB0DB94", 18),
    "DOT": ("0x7083609fCE4d1d8Dc0C979AAb8c869Ea2C873402", 18),
}
GAS_UNITS = 400_000  # two swaps + two approvals, rough


def _abi(name, ins, outs, mut="view"):
    return {"type": "function", "name": name, "stateMutability": mut,
            "inputs": [{"name": f"a{i}", "type": t} for i, t in enumerate(ins)],
            "outputs": [{"name": f"o{i}", "type": t} for i, t in enumerate(outs)]}


ROUTER_ABI = [
    _abi("getAmountsOut", ["uint256", "address[]"], ["uint256[]"]),
    _abi("swapExactTokensForTokens", ["uint256", "uint256", "address[]", "address", "uint256"], ["uint256[]"], "nonpayable"),
    _abi("WETH", [], ["address"]),
]
ERC20_ABI = [
    _abi("balanceOf", ["address"], ["uint256"]),
    _abi("allowance", ["address", "address"], ["uint256"]),
    _abi("approve", ["address", "uint256"], ["bool"], "nonpayable"),
    _abi("decimals", [], ["uint8"]),
    _abi("symbol", [], ["string"]),
]


def stop(m):
    print("STOP: " + m)
    sys.exit(1)


def cs(addr):
    return Web3.to_checksum_address(addr.lower())


def quote(router, amount_in, path):
    try:
        return router.functions.getAmountsOut(amount_in, path).call()[-1]
    except Exception:
        return None


# ---------- pure logic (tested without a chain) ----------

def find_best(routers, usdt_addr, tokens, trade_wei):
    """Best (buy router, sell router, token) by USDT returned minus USDT spent."""
    best = None
    for sym, tok in tokens.items():
        buys = {}
        for rn, r in routers.items():
            out = quote(r, trade_wei, [usdt_addr, tok.address])
            if out:
                buys[rn] = out
        for bn, out in buys.items():
            for sn, r in routers.items():
                if sn == bn:
                    continue
                back = quote(r, out, [tok.address, usdt_addr])
                if back and (best is None or back - trade_wei > best["gross"]):
                    best = {"sym": sym, "buy": bn, "sell": sn, "tokens": out, "back": back, "gross": back - trade_wei}
    return best


def net_usd(best, gas_price_wei, bnb_usdt):
    gas_cost = gas_price_wei * GAS_UNITS / 1e18 * bnb_usdt
    return best["gross"] / 1e18 - gas_cost, gas_cost


# ---------- chain helpers ----------

def connect():
    for url in RPCS:
        try:
            w3 = Web3(Web3.HTTPProvider(url, request_kwargs={"timeout": 15}))
            if w3.eth.chain_id == 56:
                return w3
        except Exception:
            continue
    stop("no BSC RPC answered")


def setup(w3):
    routers, tokens = {}, {}
    for name, addr in ROUTERS.items():
        try:
            c = w3.eth.contract(address=cs(addr), abi=ROUTER_ABI)
            if c.functions.WETH().call().lower() != WBNB.lower():
                raise ValueError("WETH() is not WBNB")
            routers[name] = c
        except Exception as e:
            print(f"router {name} skipped: {str(e)[:80]}")
    for sym, (addr, dec) in TOKENS.items():
        try:
            c = w3.eth.contract(address=cs(addr), abi=ERC20_ABI)
            if c.functions.symbol().call().upper() != sym or c.functions.decimals().call() != dec:
                raise ValueError("symbol or decimals mismatch")
            tokens[sym] = c
        except Exception as e:
            print(f"token {sym} skipped: {str(e)[:80]}")
    usdt = w3.eth.contract(address=cs(USDT), abi=ERC20_ABI)
    if usdt.functions.symbol().call().upper() != "USDT" or usdt.functions.decimals().call() != 18:
        stop("USDT contract check failed")
    if len(routers) < 2:
        stop("fewer than 2 usable routers")
    return routers, tokens, usdt


def send(w3, acct, fn, gas_price):
    """Estimate (fails if the call would revert), sign, send, wait. Returns True on success."""
    try:
        gas = int(fn.estimate_gas({"from": acct.address}) * 1.2)
    except Exception as e:
        print("  would revert, not sent:", str(e)[:100])
        return False
    tx = fn.build_transaction({"from": acct.address, "nonce": w3.eth.get_transaction_count(acct.address),
                               "gasPrice": gas_price, "gas": gas, "chainId": 56})
    signed = acct.sign_transaction(tx)
    raw = getattr(signed, "raw_transaction", None) or signed.rawTransaction
    h = w3.eth.send_raw_transaction(raw)
    rc = w3.eth.wait_for_transaction_receipt(h, timeout=90)
    ok = rc.status == 1
    print(f"  tx {h.hex()[:14]}... {'ok' if ok else 'FAILED'}")
    return ok


def ensure_allowance(w3, acct, token, spender, amount, gas_price):
    if token.functions.allowance(acct.address, spender).call() >= amount:
        return True
    return send(w3, acct, token.functions.approve(spender, amount), gas_price)


def swap(w3, acct, router, amount_in, min_out, path, gas_price):
    fn = router.functions.swapExactTokensForTokens(amount_in, min_out, path, acct.address, int(time.time()) + 90)
    return send(w3, acct, fn, gas_price)


def sell_all(w3, acct, routers, usdt, tok, amount, gas_price, slip):
    """Sell a token balance back to USDT on whichever router pays most."""
    best = None
    for rn, r in routers.items():
        out = quote(r, amount, [tok.address, usdt.address])
        if out and (best is None or out > best[1]):
            best = (rn, out)
    if not best:
        print("  no router can buy it back right now")
        return False
    r = routers[best[0]]
    if not ensure_allowance(w3, acct, tok, r.address, amount, gas_price):
        return False
    return swap(w3, acct, r, amount, int(best[1] * (1 - slip)), [tok.address, usdt.address], gas_price)


def execute(w3, acct, routers, tokens, usdt, best, trade_wei, gas_price, a):
    tok = tokens[best["sym"]]
    rb, rs = routers[best["buy"]], routers[best["sell"]]
    print(f"LIVE trade: buy {best['sym']} on {best['buy']}, sell on {best['sell']}")
    if not ensure_allowance(w3, acct, usdt, rb.address, trade_wei, gas_price):
        return
    before = tok.functions.balanceOf(acct.address).call()
    if not swap(w3, acct, rb, trade_wei, int(best["tokens"] * (1 - a.slippage)), [usdt.address, tok.address], gas_price):
        return
    got = tok.functions.balanceOf(acct.address).call() - before
    # sell leg must at least break even, otherwise it reverts and we unwind below
    ok = ensure_allowance(w3, acct, tok, rs.address, got, gas_price) and \
        swap(w3, acct, rs, got, trade_wei, [tok.address, usdt.address], gas_price)
    if not ok:
        print("  sell leg failed, selling the token back at the best price")
        sell_all(w3, acct, routers, usdt, tok, tok.functions.balanceOf(acct.address).call(), gas_price, 0.01)


def cleanup(w3, acct, routers, tokens, usdt, gas_price):
    """Sell any leftover allowlisted token worth more than ~1 USDT."""
    for sym, tok in tokens.items():
        bal = tok.functions.balanceOf(acct.address).call()
        if bal <= 0:
            continue
        worth = max([quote(r, bal, [tok.address, usdt.address]) or 0 for r in routers.values()])
        if worth > 10 ** 18:
            print(f"cleanup: selling leftover {sym} (~{worth / 1e18:.2f} USDT)")
            sell_all(w3, acct, routers, usdt, tok, bal, gas_price, 0.01)


# ---------- main loop ----------

def cycle(w3, acct, routers, tokens, usdt, a, state):
    gas_price = w3.eth.gas_price
    if gas_price > a.max_gwei * 10 ** 9:
        print(f"gas price {gas_price / 1e9:.2f} gwei is above the cap {a.max_gwei}; skipping")
        return
    first = next(iter(routers.values()))
    bnb_usdt = (quote(first, 10 ** 18, [cs(WBNB), usdt.address]) or 0) / 1e18
    trade_wei = int(a.trade_usdt * 10 ** 18)
    best = find_best(routers, usdt.address, tokens, trade_wei)
    if not best:
        print(time.strftime("%H:%M:%S"), "no quotes")
        return
    net, gas_cost = net_usd(best, gas_price, bnb_usdt)
    print(f"{time.strftime('%H:%M:%S')} best: {best['sym']} buy {best['buy']} -> sell {best['sell']}  "
          f"gross {best['gross'] / 1e18:+.4f}  gas ~{gas_cost:.4f}  net {net:+.4f} USDT")
    if net < a.min_profit_usd:
        return
    if a.mode != "live":
        print("  DRY RUN: this would be traded in live mode")
        return
    if state["trades"] >= a.max_trades:
        print("  max trades for this run reached")
        return
    usdt_bal = usdt.functions.balanceOf(acct.address).call()
    bnb_bal = w3.eth.get_balance(acct.address)
    if usdt_bal < trade_wei or bnb_bal < int(a.min_bnb * 1e18):
        print(f"  not enough funds (USDT {usdt_bal / 1e18:.2f}, BNB {bnb_bal / 1e18:.4f})")
        return
    state["trades"] += 1
    execute(w3, acct, routers, tokens, usdt, best, trade_wei, gas_price, a)


def main():
    p = argparse.ArgumentParser(description="BSC DEX arbitrage bot")
    p.add_argument("--mode", choices=["dry", "live"], default="dry")
    p.add_argument("--trade-usdt", type=float, default=20.0, help="USDT used per trade")
    p.add_argument("--min-profit-usd", type=float, default=0.10, help="minimum profit after gas")
    p.add_argument("--slippage", type=float, default=0.003, help="max slippage on the buy leg (0.003 = 0.3%%)")
    p.add_argument("--max-gwei", type=float, default=5.0, help="skip when gas price is above this")
    p.add_argument("--min-bnb", type=float, default=0.003, help="keep at least this much BNB for gas")
    p.add_argument("--stop-below-usdt", type=float, default=0.0, help="stop when the USDT balance is below this")
    p.add_argument("--max-trades", type=int, default=3, help="max live trades per run")
    p.add_argument("--poll", type=int, default=20, help="seconds between checks")
    p.add_argument("--loop-minutes", type=float, default=0, help="0 = one check, otherwise keep checking this long")
    a = p.parse_args()
    if Web3 is None:
        stop("run: pip install web3")
    if a.trade_usdt <= 0 or a.trade_usdt > 500:
        stop("--trade-usdt must be between 0 and 500 (raise the cap in the code on purpose if you need more)")

    acct = None
    if a.mode == "live":
        if os.environ.get("LIVE_CONFIRM") != "YES":
            stop("live mode needs LIVE_CONFIRM=YES")
        key = os.environ.get("BOT_PRIVATE_KEY", "").strip()
        expected = os.environ.get("BOT_ADDRESS", "").strip()
        if not key or not expected:
            stop("set BOT_PRIVATE_KEY and BOT_ADDRESS")
        acct = Web3().eth.account.from_key(key)
        if acct.address != cs(expected):
            stop("BOT_PRIVATE_KEY does not belong to BOT_ADDRESS; refusing to run")
        print("wallet:", acct.address)

    w3 = connect()
    routers, tokens, usdt = setup(w3)
    print(f"mode {a.mode}; routers {list(routers)}; tokens {list(tokens)}; trade {a.trade_usdt} USDT")
    state = {"trades": 0}
    end = time.time() + a.loop_minutes * 60
    errors = 0
    while True:
        try:
            if acct:
                cleanup(w3, acct, routers, tokens, usdt, w3.eth.gas_price)
                if usdt.functions.balanceOf(acct.address).call() < int(a.stop_below_usdt * 1e18):
                    stop(f"USDT balance is below {a.stop_below_usdt}; stopping")
            cycle(w3, acct, routers, tokens, usdt, a, state)
            errors = 0
        except SystemExit:
            raise
        except Exception as e:
            errors += 1
            print("error:", str(e)[:200])
            if errors >= 5:
                stop("5 errors in a row")
        if time.time() >= end:
            return
        time.sleep(a.poll)


if __name__ == "__main__":
    main()
