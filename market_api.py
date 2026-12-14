"""Predict.fun's authenticated GET endpoints for market data."""
import datetime as dt
import os
import tempfile
from pathlib import Path

import requests

BASE = "https://api.predict.fun/v1"
SERIES = "btc-updown-5m"
KEY_FILE = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "BTC5mPaper" / "predict-api-key"

class APIError(ConnectionError):
    def __init__(self, status, reset_seconds=None):
        self.status = status
        self.reset_seconds = reset_seconds
        super().__init__(f"Predict API HTTP {status}")

def api_key():
    value = os.environ.get("PREDICT_API_KEY", "").strip()
    if value:
        return value
    try:
        return KEY_FILE.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return ""

def get(path, key):
    response = requests.get(BASE + path, headers={"x-api-key": key}, timeout=6, allow_redirects=False)
    if response.status_code != 200:
        reset = response.headers.get("RateLimit-Reset", "") if response.status_code == 429 else ""
        raise APIError(response.status_code, int(reset) if reset.isdecimal() else None)
    payload = response.json()
    if payload.get("success") is not True or not isinstance(payload.get("data"), dict):
        raise ValueError("Predict API 返回格式异常")
    return payload["data"]

def install_key(value):
    if not isinstance(value, str):
        raise ValueError("请输入 Predict.fun API Key")
    key = value.strip()
    if not key or len(key) > 512 or any(c.isspace() or not c.isascii() for c in key):
        raise ValueError("请输入有效的 Predict.fun API Key")
    if os.environ.get("PREDICT_API_KEY", "").strip():
        raise ValueError("当前使用系统环境变量 PREDICT_API_KEY，请更新该变量后重启")
    series = get(f"/series/{SERIES}", key)
    if series.get("slug") != SERIES:
        raise ValueError("API Key 未能读取 BTC 五分钟市场")
    KEY_FILE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = tempfile.NamedTemporaryFile(dir=KEY_FILE.parent, mode="w", encoding="utf-8", delete=False)
    try:
        with temp:
            temp.write(key)
        Path(temp.name).replace(KEY_FILE)
    finally:
        Path(temp.name).unlink(missing_ok=True)

def metadata(start, key):
    slug = f"{SERIES}-{start}"
    category = get(f"/categories/{slug}", key)
    if category.get("slug") != slug or category.get("seriesSlug") != SERIES:
        raise ValueError("预测市场与当前轮次不符")
    start_at = int(dt.datetime.fromisoformat(category["startsAt"]).timestamp())
    ends_at = int(dt.datetime.fromisoformat(category["endsAt"]).timestamp())
    if start_at != start or ends_at != start + 300 or category.get("resolutionProvider") != "CHAINLINK":
        raise ValueError("轮次区间或结算来源不符")
    detail = category.get("variantDetails") or {}
    prices = detail.get("upDown") or detail.get("crypto") or category.get("variantData") or {}
    markets = category["markets"]
    if not markets:
        raise APIError(404)
    if len(markets) != 1:
        raise ValueError("BTC 五分钟市场数量异常")
    market = markets[0]
    outcomes = {o["indexSet"]: o["name"].casefold() for o in market["outcomes"]}
    if outcomes not in ({1: "up", 2: "down"}, {1: "yes", 2: "no"}):
        raise ValueError("预测市场方向顺序异常")
    return {
        "marketId": market["id"], "fee": market["feeRateBps"] / 10000,
        "startPrice": prices.get("startPrice"), "endPrice": prices.get("endPrice"),
        "tradingStatus": market["tradingStatus"], "status": market["status"], "source": "api",
    }
