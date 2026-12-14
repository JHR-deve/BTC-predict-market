"""Read final BTC five-minute payouts from Predict's deployed BNB contracts."""
from functools import lru_cache

import requests

RPC_URLS = (
    "https://bsc-dataseed-public.bnbchain.org",
    "https://bsc-rpc.publicnode.com",
)
ADAPTER = "0x77620FAb2969dF2D5696F1f081940E416Cf17cA5"
# BTC/USDT Top-of-Book DataLink, verified against the adapter's 300s round logs.
FEED = "0003ef42b4d20a19409a187c39670a6f5be7ce17fc78c290d25eb45bbf769d37"

def word(value):
    return f"{value:064x}"

def call(address, data):
    for url in RPC_URLS:
        try:
            response = requests.post(url, json={
                "jsonrpc": "2.0", "id": 1, "method": "eth_call",
                "params": [{"to": address, "data": "0x" + data}, "finalized"],
            }, timeout=5)
            response.raise_for_status()
            value = response.json().get("result", "")
            if value.startswith("0x") and len(value) > 2 and (len(value)-2) % 64 == 0:
                return value[2:]
        except (requests.RequestException, ValueError):
            continue
    raise ConnectionError("BNB Chain finalized state unavailable")

def start_price(start):
    # prices(bytes32,uint32) returns (int192 value, bool isSet).
    data = call(ADAPTER, "212a8589" + FEED + word(start))
    value, is_set = int(data[:64], 16), int(data[64:128], 16)
    return value / 1e18 if is_set == 1 and 0 < value < 2**191 else None

@lru_cache(maxsize=1)
def conditional_tokens():
    return "0x" + call(ADAPTER, "a629b43f")[-40:]  # CTF()

def round_payout(start):
    # The adapter's active series index is part of the round key.
    index = int(call(ADAPTER, "a45d7bc4" + FEED + word(300)), 16)
    key = call(ADAPTER, "61eae615" + FEED + word(300) + word(index) + word(start))
    question = call(ADAPTER, "a23ad88d" + key)  # rounds(bytes32)
    if not int(question, 16):
        return None
    ctf = conditional_tokens()
    condition = call(ctf, "852c6ae2" + ADAPTER[2:].zfill(64) + question + word(2))
    denominator = int(call(ctf, "dd34de67" + condition), 16)
    if not denominator:
        return None
    up = int(call(ctf, "0504c814" + condition + word(0)), 16)
    down = int(call(ctf, "0504c814" + condition + word(1)), 16)
    if up + down != denominator or 2 * up not in (0, denominator, 2 * denominator):
        raise ValueError("Unexpected BTC round payout vector")
    return up / denominator
