"""Public Predict.fun market page and its live market-data stream."""
import datetime as dt
import asyncio
import json
import re
import time
import requests
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

import market_api

website_retry_at = 0.0
STATUS_FRESH = 4
clock_offset = 0.

def market_time():
    return time.time() + clock_offset

def sample_clock():
    samples = []
    with requests.Session() as session:
        for _ in range(3):
            before = time.time()
            response = session.get(f"{BINANCE_SPOT}/time", timeout=3, headers={"Cache-Control":"no-cache"})
            after = time.time()
            response.raise_for_status()
            samples.append((after-before, response.json()["serverTime"]/1000 - (after+before)/2))
    return min(samples)

async def sync_clock():
    global clock_offset
    while True:
        try:
            elapsed, offset = await asyncio.to_thread(sample_clock)
            if 0 <= elapsed < 1.5 and abs(offset) < 30:
                clock_offset = offset
        except (OSError, ValueError, KeyError):
            pass
        await asyncio.sleep(60)

def market_availability(meta):
    if meta["tradingStatus"] in ("CANCEL_ONLY", "CLOSED") or meta["status"] in ("PAUSED", "RESOLVED", "REMOVED"):
        return "closed"
    if meta["tradingStatus"] == "MATCHING_NOT_ENABLED":
        return "matching_disabled"
    if meta["tradingStatus"] == "OPEN" and meta["status"] in ("REGISTERED", "UNPAUSED", "PRICE_PROPOSED", "PRICE_DISPUTED"):
        return "open"
    return "waiting_status"

def url(start):
    return f"https://predict.fun/market/btc-updown-5m-{start}"

def metadata(start):
    key = market_api.api_key()
    if key:
        return market_api.metadata(start, key)
    return website_metadata(start)

def website_metadata(start):
    global website_retry_at
    if time.monotonic() < website_retry_at:
        raise PermissionError("Predict.fun 网页访问受限，等待后再试")
    response = requests.get(url(start), timeout=8)
    if response.status_code in (403, 429):
        website_retry_at = time.monotonic() + 120
        raise PermissionError(f"Predict.fun 网页访问受限（HTTP {response.status_code}）")
    response.raise_for_status()
    html = response.text.replace(r'\"', '"')
    for match in re.finditer(r'"marketData":\[', html):
        row = json.JSONDecoder().raw_decode(html[match.end():])[0]
        if (row.get("priceFeedSymbol") == "BTCUSDT" and row.get("priceFeedProvider") == "CHAINLINK"
            and int(dt.datetime.fromisoformat(row["startPricePublishTime"]).timestamp()) == start):
            fee = re.search(r'"takerFeeBps":(\d+)', html)
            return row | {"fee": int(fee[1]) / 10000 if fee else None, "source": "website"}
    raise ValueError("market metadata missing or wrong round")

async def watch(start, publish, notice, publish_price=None, publish_status=None):
    failures = 0
    last_error = None
    while market_time() < start + 300:
        key = None
        try:
            key = market_api.api_key()
            if key:
                await watch_api(start, key, publish, publish_status, push=True)
                continue
            if publish_status:
                publish_status(start, "missing_key")
            from playwright.async_api import async_playwright

            meta = await asyncio.to_thread(website_metadata, start)
            async with async_playwright() as p:
                browser = await p.chromium.launch(channel="msedge")
                page = await browser.new_page()
                last = time.monotonic()
                def frame(data):
                    nonlocal last
                    msg = json.loads(data)
                    if publish_price and msg.get("topic") == "chainlinkAssetPriceUpdate/" + str(meta["priceFeedId"]):
                        publish_price(msg["data"])
                        return
                    if msg.get("topic") != "predictOrderbook/" + str(meta["marketId"]):
                        return
                    book = msg["data"]
                    if str(book.get("marketId")) == str(meta["marketId"]):
                        if publish(start, meta, book):
                            last = time.monotonic()
                def socket(ws):
                    if ws.url.split("?")[0] == "wss://ws.predict.fun/ws":
                        ws.on("framereceived", frame)
                page.on("websocket", socket)
                await page.goto(url(start),wait_until="domcontentloaded",timeout=20000)
                while market_time() < start+300 and time.monotonic()-last < 25 and browser.is_connected() and not market_api.api_key():
                    await asyncio.sleep(1)
                await browser.close()
                if market_time() < start+300 and not market_api.api_key():
                    raise ConnectionError("25 s without a fresh book or browser closed")
        except Exception as exc:
            failures += 1
            status = getattr(exc, "status", None)
            reason = {401: "auth", 403: "access", 404: "missing_round", 429: "rate_limit"}.get(status, "connection")
            if key and publish_status:
                publish_status(start, reason)
            if reason != "missing_round" and str(exc) != last_error:
                notice(start, str(exc)[:150])
            last_error = str(exc)
            if reason == "rate_limit" and exc.reset_seconds is not None:
                delay = exc.reset_seconds + 1
            elif reason in ("auth", "access", "rate_limit") or not key:
                delay = 30
            elif reason == "missing_round":
                delay = 3
            else:
                delay = min(12, 2**min(3, failures))
            for _ in range(delay):
                if market_time() >= start+300 or (key is not None and market_api.api_key() != key):
                    break
                await asyncio.sleep(1)

async def stream_books(start, key, meta, publish, status, stream):
    market = str(meta["marketId"])
    while market_time() < start + 300:
        connected = False
        try:
            async with connect("wss://ws.predict.fun/ws", additional_headers={"x-api-key": key},
                               open_timeout=4, close_timeout=1) as ws:
                connected = True
                for i, prefix in enumerate(("predictTradingStatus/", "predictOrderbook/"), 1):
                    await ws.send(json.dumps({"method":"subscribe", "requestId":i, "params":[prefix+market]}))
                while market_time() < start + 300:
                    msg = json.loads(await asyncio.wait_for(ws.recv(), 20))
                    topic, data = msg.get("topic"), msg.get("data")
                    if msg.get("success") is False:
                        raise ConnectionError("Predict subscription rejected")
                    if topic == "heartbeat":
                        await ws.send(json.dumps({"method":"heartbeat", "data":data}))
                    elif topic == "predictTradingStatus/"+market:
                        stream["blocked"] = data.get("tradingStatus") != "OPEN"
                        if stream["blocked"] and status:
                            status(start, market_availability(meta | {"tradingStatus":data.get("tradingStatus")}), meta)
                    elif topic == "predictOrderbook/"+market and str(data.get("marketId")) == market:
                        if not stream["blocked"] and publish(start, meta, data):
                            stream["last"] = time.monotonic()
        except (OSError, WebSocketException, ValueError, KeyError, TypeError):
            pass
        stream.update(last=0, blocked=False)
        if status and connected:
            status(start, "waiting_status")
        await asyncio.sleep(2)

async def watch_api(start, key, publish, publish_status=None, *, push=False):
    stream = {"blocked":False, "last":0, "market":None, "task":None}
    try:
        await poll_market(start, key, publish, publish_status, push, stream)
    finally:
        if stream["task"]:
            stream["task"].cancel()
            await asyncio.gather(stream["task"], return_exceptions=True)

async def poll_market(start, key, publish, publish_status, push, stream):
    while market_time() < start + 300 and market_api.api_key() == key:
        meta = await asyncio.to_thread(market_api.metadata, start, key)
        if market_api.api_key() != key:
            break
        availability = market_availability(meta)
        if push and stream["market"] != meta["marketId"]:
            if stream["task"]:
                stream["task"].cancel()
                await asyncio.gather(stream["task"], return_exceptions=True)
            stream.update(market=meta["marketId"], last=0, blocked=False)
            stream["task"] = asyncio.create_task(stream_books(start, key, meta, publish, publish_status, stream))
        if stream["blocked"] and availability == "open":
            availability = "matching_disabled"
        if publish_status:
            publish_status(start, availability, meta)
        if availability == "open" and time.monotonic() - stream["last"] > 1.5:
            try:
                data = await asyncio.to_thread(market_api.get, f"/markets/{meta['marketId']}/orderbook", key)
            except market_api.APIError as exc:
                if exc.status == 404:
                    if publish_status:
                        publish_status(start, "waiting_book", meta)
                    await asyncio.sleep(1.5)
                    continue
                raise
            if market_api.api_key() != key:
                break
            if str(data["marketId"]) != str(meta["marketId"]):
                raise ValueError("Predict API returned another market's order book")
            publish(start, meta, data)
        await asyncio.sleep(1.5)
    if publish_status:
        publish_status(start, "waiting_status")

BINANCE_SPOT = "https://data-api.binance.vision/api/v3"
DISPLAY_AMPLITUDE_ROUNDS = 6


def spot_round_ranges(current, count=DISPLAY_AMPLITUDE_ROUNDS):
    earliest = current - (count - 1) * 300
    response = requests.get(f"{BINANCE_SPOT}/klines", params={
        "symbol": "BTCUSDT", "interval": "5m", "startTime": earliest * 1000,
        "endTime": (current + 300) * 1000 - 1, "limit": count,
    }, timeout=5)
    response.raise_for_status()
    ranges = {}
    for row in response.json():
        start = row[0] // 1000
        low, high = float(row[3]), float(row[2])
        if row[0] == start * 1000 and start in range(earliest, current + 1, 300) and 0 < low <= high < float("inf"):
            ranges[start] = (low, high)
    return ranges


async def watch_reference(publish):
    last_push = 0.
    async def stream():
        nonlocal last_push
        while True:
            try:
                async with connect("wss://data-stream.binance.vision/ws/btcusdt@bookTicker",
                                   open_timeout=4, close_timeout=1) as ws:
                    while True:
                        msg = json.loads(await asyncio.wait_for(ws.recv(), 4))
                        if msg["s"] == "BTCUSDT":
                            publish(market_time(), (float(msg["b"]) + float(msg["a"]))/2)
                            last_push = time.monotonic()
            except (OSError, WebSocketException, KeyError, ValueError):
                await asyncio.sleep(1)
    task = asyncio.create_task(stream())
    try:
        await reference_fallback(publish, lambda: time.monotonic()-last_push < 2)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

async def reference_fallback(publish, receiving):
    while True:
        try:
            if receiving():
                await asyncio.sleep(.5)
                continue
            requested = market_time()
            response = await asyncio.to_thread(
                requests.get, f"{BINANCE_SPOT}/ticker/bookTicker",
                params={"symbol": "BTCUSDT"}, timeout=5,
            )
            response.raise_for_status()
            row = response.json()
            if row["symbol"] == "BTCUSDT" and not receiving():
                price = (float(row["bidPrice"]) + float(row["askPrice"])) / 2
                publish(requested, price)
        except (requests.RequestException, ValueError, KeyError):
            await asyncio.sleep(10)
        await asyncio.sleep(2)
