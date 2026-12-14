import asyncio
import collections
import heapq
import json
import math
import os
import re
import sqlite3
import sys
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

import market_api
from feed import DISPLAY_AMPLITUDE_ROUNDS, STATUS_FRESH, market_time, sync_clock, spot_round_ranges, watch, watch_reference
from paper import (
    AUTO_GROUPS, FILTER_GROUPS, FRESH, GROUPS, INITIAL_BALANCE, MAX_AMPLITUDE_LOOKBACK, SIDES,
    adaptive_buy_amount, adaptive_second_exit, amplitude_lookback, can_open_pair, entry_filter_status, entry_rules,
    event, exit_rules, fresh, initial, levels, manual_buy, pair,
    preview_entry, preview_exit, request_stop, settle, step, step_manual,
    stop_ready, strategy_rules, submit_manual,
)
from settlement import round_payout, start_price

ROOT=Path(__file__).resolve().parent
DATA = Path(os.environ.get("PAPER_DATA_DIR", ROOT))
PORT=8765
lock=threading.RLock()
key_lock = threading.Lock()
controller_closed = threading.Event()
db=sqlite3.connect(DATA/"paper.sqlite",check_same_thread=False)
db.execute("pragma journal_mode=WAL")
db.execute("pragma journal_size_limit=8388608")
db.execute("create table if not exists journal (id integer primary key, payload text)")
db.execute("""create table if not exists round_archive
              (entry_key text primary key, account text, started_at integer, success integer, detail blob)""")
db.execute("create index if not exists round_archive_window on round_archive(account, started_at)")
db.execute("create table if not exists detail_archive (kind text, payload blob)")
db.execute("""create table if not exists account_adjustments
              (id integer primary key, account text not null, at real not null, changes text not null)""")
db.execute("create index if not exists account_adjustments_history on account_adjustments(account, id)")
row=db.execute("select payload from journal where id=1").fetchone()
s=json.loads(row[0]) if row else initial()
for position in s["rounds"].values():
    if position["status"] == "open":
        for leg in position["legs"].values():
            leg.pop("exit_confirm", None)
for group in GROUPS:
    s["cash"].setdefault(group, INITIAL_BALANCE)
metrics=s.setdefault("metrics",{"frames":0,"reconnects":0,"stale":0,"out_of_order":0,"max_gap":0})
books={}
market_states = {}
prices = collections.deque(maxlen=320)
references = collections.deque(maxlen=320)
starts = {}
spot_ranges = {}
latencies=collections.deque(maxlen=5000)

def packed(value):
    return zlib.compress(json.dumps(value, ensure_ascii=False).encode("utf-8"))


def archived_entry_results(earliest, latest):
    window = "from round_archive where account='A' and started_at between ? and ?"
    count, successes = db.execute(
        "select count(*), coalesce(sum(success), 0) " + window, (max(0, earliest), latest)
    ).fetchone()
    recent = dict(db.execute(
        "select started_at, success " + window, (max(0, earliest, latest - 7 * 300), latest)
    )) if count else {}
    return count, successes, recent


def save(adjustment=None):
    cutoff = market_time() - 24 * 3600
    recent_positions = set(tuple(s["rounds"])[-18:])
    rounds = {k: r for k, r in s["rounds"].items()
              if r["status"] == "settled" and r["start"] < cutoff and k not in recent_positions}
    events = s["events"][:-256] if len(s["events"]) > 512 else []
    orders = s.get("manual_orders", [])
    old_orders = [o for o in orders[:-20] if o["status"] != "pending"]
    saved = s
    if rounds or events or old_orders:
        saved = s.copy()
        if rounds:
            totals = {g: list(v) for g, v in s.get("archive_totals", {}).items()}
            for position in rounds.values():
                total = totals.setdefault(position["group"], [0, 0.0])
                total[0] += 1
                total[1] += position["pnl"]
            saved["archive_totals"] = totals
            saved["rounds"] = {k: r for k, r in s["rounds"].items() if k not in rounds}
        if events:
            counts = collections.Counter(s.get("archive_counts", {}))
            counts.update(event[3] for event in events)
            saved["archive_counts"] = dict(counts)
            saved["events"] = s["events"][len(events):]
        if old_orders:
            kept_ids = {o["id"] for o in old_orders}
            saved["manual_orders"] = [o for o in orders if o["id"] not in kept_ids]
    with db:
        if rounds:
            db.executemany("insert into round_archive values (?,?,?,?,?)", [
                (k, r["group"], r["start"], int(all(leg["sell"] == "done" for leg in r["legs"].values())), packed(r))
                for k, r in rounds.items()
            ])
        for kind, records in (("events", events), ("manual_orders", old_orders)):
            if records:
                db.execute("insert into detail_archive values (?,?)", (kind, packed(records)))
        if adjustment is not None:
            db.execute("insert into account_adjustments(account, at, changes) values (?,?,?)", adjustment)
        db.execute("insert or replace into journal values (1,?)", (json.dumps(saved, ensure_ascii=False),))
    if saved is not s:
        s.update(saved)


ACCOUNT_PAGE_SIZE = 20
MANUAL_DEFAULTS = {
    "recovery_pct": 75,
    "one_tap_buy": False,
    "one_tap_sell": False,
    "buy_presets": [1, 5, 10],
    "sell_presets": [{"unit": "pct", "value": value} for value in (25, 50, 75)],
}


def manual_settings():
    return MANUAL_DEFAULTS | s.get("manual_settings", {})


def update_manual_settings(changes):
    if not changes or not changes.keys() <= MANUAL_DEFAULTS.keys():
        raise ValueError("无效的手动交易设置")
    settings = manual_settings()
    for name in ("one_tap_buy", "one_tap_sell"):
        if name in changes:
            if type(changes[name]) is not bool:
                raise ValueError("无效的一键交易设置")
            settings[name] = changes[name]
    if "recovery_pct" in changes:
        value = number(changes["recovery_pct"])
        if not .01 <= value <= 100:
            raise ValueError("卖出份额目标须在 0.01% 至 100% 之间")
        settings["recovery_pct"] = value
    if "buy_presets" in changes:
        presets = changes["buy_presets"]
        if not isinstance(presets, list) or len(presets) != 3 or any(number(v) < 1 for v in presets):
            raise ValueError("请填写三个至少为 1 U 的买入金额")
        settings["buy_presets"] = presets
    if "sell_presets" in changes:
        presets = changes["sell_presets"]
        if not isinstance(presets, list) or len(presets) != 3:
            raise ValueError("请填写三个卖出快捷选项")
        for preset in presets:
            if not isinstance(preset, dict) or preset.keys() != {"unit", "value"} or preset["unit"] not in ("shares", "pct"):
                raise ValueError("卖出单位须为份额或持仓百分比")
            value = number(preset["value"])
            if value < .01 or (preset["unit"] == "pct" and value > 100):
                raise ValueError("卖出份额至少为 0.01 份，百分比须在 0.01% 至 100% 之间")
        settings["sell_presets"] = presets
    previous = s.get("manual_settings")
    s["manual_settings"] = settings
    try:
        save()
    except sqlite3.Error:
        if previous is None:
            s.pop("manual_settings")
        else:
            s["manual_settings"] = previous
        raise


def settled_positions(group):
    return (r for r in s["rounds"].values() if r["group"] == group and r["status"] == "settled")


def settled_total(group):
    count, realized = s.get("archive_totals", {}).get(group, (0, 0.0))
    positions = list(settled_positions(group))
    return count + len(positions), realized + sum(r["pnl"] for r in positions)


def displayed_pnl(group, realized):
    return realized + s.get("pnl_offsets", {}).get(group, 0.0)


def account_values(group, realized):
    return {"cash": f'{s["cash"][group]:.4f}', "pnl": f"{displayed_pnl(group, realized):.4f}"}


def settlement_detail(position):
    up = position["result"]
    legs = position["legs"]
    return {
        "start": position["start"], "up": up, "pnl": position["pnl"],
        "cost": sum(leg["cost"] for leg in legs.values()),
        "proceeds": sum(leg["cash"] for leg in legs.values()),
        "payout": sum((leg["qty"] - leg["sold"]) * (up if side == "Up" else 1 - up)
                      for side, leg in legs.items()),
    }


def account_page(group, section, before):
    limit = ACCOUNT_PAGE_SIZE + 1
    if section == "adjustments":
        rows = db.execute(
            """select id, at, changes from account_adjustments
               where account=? and id<? order by id desc limit ?""", (group, before, limit)
        ).fetchall()
        return {"items": [{"at": at, "changes": json.loads(changes)} for _, at, changes in rows[:ACCOUNT_PAGE_SIZE]],
                "next": rows[ACCOUNT_PAGE_SIZE - 1][0] if len(rows) > ACCOUNT_PAGE_SIZE else None}
    if section != "settlements":
        raise ValueError("未知的账户记录类型")
    rows = db.execute(
        """select started_at, detail from round_archive
           where account=? and started_at<? order by started_at desc limit ?""", (group, before, limit)
    ).fetchall()
    # A position may move to the archive between requests. The cursor follows the round timestamp.
    recent = heapq.nlargest(limit, (r for r in settled_positions(group) if r["start"] < before),
                            key=lambda r: r["start"])
    positions = {start: data for start, data in rows}
    positions.update((r["start"], r) for r in recent)
    starts = sorted(positions, reverse=True)[:limit]
    items = []
    for start in starts[:ACCOUNT_PAGE_SIZE]:
        position = positions[start]
        if isinstance(position, bytes):
            position = json.loads(zlib.decompress(position))
        items.append(settlement_detail(position))
    return {"items": items, "next": starts[ACCOUNT_PAGE_SIZE - 1] if len(starts) > ACCOUNT_PAGE_SIZE else None}


def account_amount(value):
    if not isinstance(value, str) or not re.fullmatch(r"-?[0-9]+(?:\.[0-9]{1,4})?", value):
        raise ValueError("金额最多填写四位小数")
    amount = float(value)
    if not math.isfinite(amount) or math.ulp(amount) > .0001:
        raise ValueError("金额超出可精确记录的范围")
    return amount or 0.0


def adjust_account(group, requested):
    if group not in GROUPS or not isinstance(requested, dict) or not requested or not requested.keys() <= {"cash", "pnl"}:
        raise ValueError("无效的账户调整")
    _, realized = settled_total(group)
    values = account_values(group, realized)
    changes = {}
    for field, change in requested.items():
        if not isinstance(change, dict):
            raise ValueError("无效的账户调整")
        before, after = account_amount(change.get("before")), account_amount(change.get("after"))
        if before != float(values[field]):
            return {"message": "账户金额已更新，请核对最新金额后再保存", "values": values}, 409
        if field == "cash" and after < 0:
            raise ValueError("可用余额不能小于 0")
        if after != before:
            changes[field] = [before, after]
    if not changes:
        return {"message": "金额未变更", "values": values}, 200
    original_cash = s["cash"][group]
    original_offsets = s.get("pnl_offsets")
    if "cash" in changes:
        s["cash"][group] = changes["cash"][1]
    if "pnl" in changes:
        s["pnl_offsets"] = (original_offsets or {}) | {group: changes["pnl"][1] - realized}
    try:
        save((group, time.time(), json.dumps(changes)))
    except sqlite3.Error:
        s["cash"][group] = original_cash
        if original_offsets is None:
            s.pop("pnl_offsets", None)
        else:
            s["pnl_offsets"] = original_offsets
        raise
    return {"message": "已保存调整", "values": account_values(group, realized)}, 200

def publish_status(start, availability, meta=None):
    with lock:
        market_id = str(meta["marketId"]) if meta else None
        previous = market_states.get(start)
        market_states[start] = (availability, market_id, market_time())
        if availability != "open" or not previous or previous[:2] != ("open", market_id):
            books.pop(start, None)
        if meta and meta.get("startPrice") is not None:
            starts[start] = meta["startPrice"]

def available_book(start, now):
    availability, market_id, checked = market_states.get(start, ("waiting_status", None, now))
    if availability != "open":
        return availability, None
    if not 0 <= now - checked <= STATUS_FRESH:
        return "waiting_status", None
    book = books.get(start)
    if (not fresh(book, now) or book["source"] != "api" or book["market"] != market_id
            or not (book["asks"] or book["bids"])):
        return "waiting_book", None
    return "open", book

def publish(start,meta,b):
    with lock:
        now=market_time()
        ts=b["updateTimestampMs"]/1000
        old=books.get(start)
        if old and old["source_ts"]>=ts:
            metrics["out_of_order"]+=1
            return False
        if not -0.5<=now-ts<=3:
            metrics["stale"]+=1
            return False
        if old:metrics["max_gap"]=max(metrics["max_gap"],now-old["rx"])
        asks, bids = ([(p, q) for p, q in b[side] if 0 < p < 1 and 0 < q < math.inf]
                      for side in ("asks", "bids"))
        books[start]={"ts":min(now,ts),"source_ts":ts,"rx":now,"fee":meta["fee"],"asks":asks,"bids":bids,"market":str(meta["marketId"]),"source":meta.get("source","website")}
        if meta.get("startPrice") is not None:
            starts[start] = meta["startPrice"]
        metrics["frames"]+=1
        latencies.append(now-ts)
        return True

def publish_price(data):
    when = data["publishTime"]
    price = data["price"]
    with lock:
        if not prices or when > prices[-1][0]:
            prices.append((when, price))
            if when % 300 == 0:
                starts.setdefault(when, price)

async def read_open_price(start, until):
    while market_time() < until:
        try:
            price = await asyncio.to_thread(start_price, start)
            if price is not None:
                with lock:
                    starts[start] = price
                return
        except (ConnectionError, ValueError):
            pass
        await asyncio.sleep(8)

async def watch_spot_ranges():
    history_window = None
    history_retry_at = 0
    while True:
        now = market_time()
        current = int(now) // 300 * 300
        with lock:
            if s.get("stop_round") is not None and current > s["stop_round"]:
                return
            history = amplitude_lookback(s)
            older = range(current - DISPLAY_AMPLITUDE_ROUNDS * 300, current - history * 300 - 1, -300)
            count = DISPLAY_AMPLITUDE_ROUNDS
            if history_window != (current, history) or now >= history_retry_at:
                if any(t not in spot_ranges or not spot_ranges[t][3] for t in older):
                    count = history + 1
                    history_retry_at = now + 30
                history_window = (current, history)
        try:
            ranges = await asyncio.to_thread(spot_round_ranges, current, count)
        except (OSError, ValueError, TypeError, IndexError, KeyError):
            await asyncio.sleep(10)
            continue
        now = market_time()
        with lock:
            for start, (low, high) in ranges.items():
                spot_ranges[start] = (low, high, now, start < current)
            for old in list(spot_ranges):
                if old < current - max(DISPLAY_AMPLITUDE_ROUNDS, history) * 300:
                    spot_ranges.pop(old)
        await asyncio.sleep(3)

async def load_older_targets():
    retry_at = {}
    while True:
        now = market_time()
        current = int(now) // 300 * 300
        with lock:
            if s.get("stop_round") is not None and current > s["stop_round"]:
                return
            oldest = current - amplitude_lookback(s) * 300
            missing = [start for start in range(current - DISPLAY_AMPLITUDE_ROUNDS * 300, oldest - 1, -300)
                       if start not in starts and now >= retry_at.get(start, 0)][:4]
        if missing:
            results = await asyncio.gather(*(asyncio.to_thread(start_price, start) for start in missing), return_exceptions=True)
            with lock:
                for start, result in zip(missing, results):
                    if isinstance(result, (int, float)) and math.isfinite(result) and result > 0:
                        starts[start] = result
                    else:
                        retry_at[start] = market_time() + 30
        retry_at = {start: until for start, until in retry_at.items() if start >= oldest and until > now}
        await asyncio.sleep(3)


def amplitude_values(start):
    strike = starts.get(start)
    band = spot_ranges.get(start)
    if strike is None or band is None:
        return None
    low, high, _, _ = band
    return round(low - strike, 2), round(high - strike, 2)


def completed_amplitudes():
    return {start: values for start, (_, _, _, closed) in spot_ranges.items()
            if closed and (values := amplitude_values(start)) is not None}

def publish_reference(when, price):
    if not math.isfinite(price) or price <= 0:
        return
    with lock:
        if not references or when > references[-1][0]:
            if references and int(when) == int(references[-1][0]):
                references.pop()
            references.append((when, price))

def notice(start,msg):
    with lock:
        metrics["reconnects"]+=1
        event(s,"行情",start,"重连",msg)
        save()

async def resolve(start):
    up = await asyncio.to_thread(round_payout, start)
    if up is None:
        return
    with lock:
        for r in s["rounds"].values():
            if r["start"]==start:settle(s,r,up,source="BNB Chain 已确认")
        save()

async def engine():
    running={};lastsave=0;retry={};pending={};previous=None;sampled=0
    asyncio.create_task(sync_clock())
    reference_task = asyncio.create_task(watch_reference(publish_reference))
    asyncio.create_task(watch_spot_ranges())
    asyncio.create_task(load_older_targets())
    while True:
        now=market_time();current=int(now)//300*300
        with lock:
            if controller_closed.is_set():
                save()
                return
            if stop_ready(s, now):
                event(s, "设置", s["stop_round"], "交易程序已停止", "当前轮处理完毕")
                s["trade_stopped"] = True
                save()
                return
            stop_round = s.get("stop_round")
        active_rounds = (current, current + 300) if stop_round is None else ((current,) if current <= stop_round else ())
        if reference_task.done() and active_rounds:
            reference_task = asyncio.create_task(watch_reference(publish_reference))
        elif not active_rounds and not reference_task.done():
            reference_task.cancel()
        if previous != current and active_rounds:
            with lock:
                visible = (current - index * 300 for index in range(DISPLAY_AMPLITUDE_ROUNDS))
                missing_starts = [t for t in visible if starts.get(t) is None]
            for t in missing_starts:
                asyncio.create_task(read_open_price(t, current + 300))
        for t in active_rounds:
            if t not in running:running[t]=asyncio.create_task(watch(t,publish,notice,publish_price,publish_status))
        for t,task in list(running.items()):
            if t not in active_rounds:
                task.cancel()
                running.pop(t)
                with lock:
                    market_states.pop(t, None)
                    books.pop(t, None)
            elif task.done():
                if not task.cancelled() and task.exception():notice(t,str(task.exception()))
                running.pop(t)
        with lock:
            now = market_time()
            stop_round = s.get("stop_round")
            if stop_round is None and previous is not None and previous!=current and f"A/{current}" not in s["rounds"]:
                reason = ("自动开仓已暂停" if s["paused"] else
                          "预买结束时未确认本轮可成交" if available_book(current, now)[0] != "open" else
                          "预买时段未满足开仓条件")
                event(s,"A",current,"跳过开仓",reason)
            previous=current
            if now-sampled>=1:
                metrics["samples"]=metrics.get("samples",0)+1
                for label,t in [("current_fresh",current),("next_fresh",current+300)]:
                    if books.get(t) and 0 <= now-books[t]["ts"] <= FRESH:
                        metrics[label]=metrics.get(label,0)+1
                sampled=now
            for old in list(books):
                if old<current:books.pop(old)
            oldest_start = current - max(DISPLAY_AMPLITUDE_ROUNDS, amplitude_lookback(s)) * 300
            for old in list(starts):
                if old < oldest_start: starts.pop(old)
            dirty=False
            nxt=current+300
            auto = strategy_rules(s)
            prebuy = stop_round is None and not s["paused"] and nxt-now<=30
            history = completed_amplitudes() if prebuy or (auto["second_exit_enabled"] and auto["second_amplitude_rules"]) else {}
            if prebuy:
                _, next_book = available_book(nxt, now)
                dirty|=pair(s,"A",nxt,next_book,now,amplitudes=history)
                for group in FILTER_GROUPS:
                    if can_open_pair(s, group, nxt) and entry_filter_status(s, nxt, group, history, archived_entry_results)["ready"]:
                        dirty |= pair(s,group,nxt,next_book,now,amplitudes=history)
            for order in s.get("manual_orders", []):
                if order["status"] == "pending":
                    dirty |= step_manual(s, order, available_book(order["start"], now)[1], now)
            settlements = set()
            for r in list(s["rounds"].values()):
                if r["status"]!="open":continue
                t=r["start"]
                if stop_round is not None and t>stop_round:continue
                dirty|=step(s,r,available_book(t, now)[1],now,amplitudes=history)
                if t+300<=now and t not in pending and now>=retry.get(t,0):
                    settlements.add(t)
            for t,task in list(pending.items()):
                if task.done():
                    if task.exception():event(s,"行情",t,"结算待重试",str(task.exception())[:120]);dirty=True
                    pending.pop(t)
            for t in sorted(settlements, key=lambda start: (start != stop_round, start))[:max(0, 2-len(pending))]:
                pending[t] = asyncio.create_task(resolve(t))
                retry[t] = now + 12
            open_starts = {r["start"] for r in s["rounds"].values() if r["status"] == "open"}
            for t in list(retry):
                if t not in open_starts and t not in pending:
                    retry.pop(t)
            if dirty or now-lastsave>10:save();lastsave=now
        await asyncio.sleep(.12)

def snapshot():
    now=market_time();cur=int(now)//300*300
    if s.get("stop_round") is not None:
        cur = min(cur, s["stop_round"])
    next_start = cur + 300
    quotes = {t: available_book(t, now) for t in (cur, next_start)}
    def short(t):
        availability, b = quotes[t]
        out = {"start": t, "strike": starts.get(t), "availability": availability}
        if not b:return out
        out.update(id=b["market"], age=now-b["ts"], fee=b["fee"], source=b.get("source","website"))
        out["depth"] = {
            side: {name: levels(b, side, buying) for name, buying in (("asks", True), ("bids", False))}
            for side in SIDES
        }
        return out
    closed_totals = {}
    for group in GROUPS:
        count, realized = settled_total(group)
        closed_totals[group] = [count, displayed_pnl(group, realized)]
    counts = collections.Counter(s.get("archive_counts", {}))
    counts.update(e[3] for e in s["events"])
    equal = s.get("equal_shares", True)
    rules = strategy_rules(s)
    history = completed_amplitudes()
    buy_amount, buy_match = adaptive_buy_amount(rules, next_start, history)
    second_floor, second_match = adaptive_second_exit(rules, cur, history)
    current_positions = {group: position for group in AUTO_GROUPS
                         if (position := s["rounds"].get(f"{group}/{cur}")) is not None}
    next_positions = {group: position for group in AUTO_GROUPS
                      if (position := s["rounds"].get(f"{group}/{next_start}")) is not None}
    previews = {
        "entry": preview_entry(quotes[next_start][1], now, equal, buy_amount),
        "exit": {
            group: {
                side: preview_exit(leg, side, quotes[cur][1], now, exit_rules(position, side, rules, history))
                for side, leg in position["legs"].items()
            }
            for group, position in current_positions.items()
        },
        "next": {group: position["legs"] for group, position in next_positions.items()},
        "next_budgets": {group: {"amount": position.get("buy_amount", 1.0), "match": position.get("buy_rule_match")}
                         for group, position in next_positions.items()},
    }
    entry_filters = {group: entry_filter_status(s, next_start, group, history, archived_entry_results) for group in FILTER_GROUPS}
    oracle_live = bool(prices and now - prices[-1][0] <= 6)
    stream = prices if oracle_live else references
    amplitudes = []
    for index in range(DISPLAY_AMPLITUDE_ROUNDS):
        start = cur - index * 300
        row = {"start": start}
        values = amplitude_values(start)
        if values is not None:
            low_delta, high_delta = values
            updated = spot_ranges[start][2]
            row.update(low=low_delta, high=high_delta, spread=round(high_delta-low_delta, 2),
                       stale=start == cur and now < cur + 300 and now-updated > 15)
        amplitudes.append(row)
    return {
        "now": now, "paused": s["paused"], "equal": equal, "rules": rules,
        "lifecycle": "draining" if s.get("stop_round") is not None else "running", "stop_round": s.get("stop_round"),
        "b_ready": entry_filters["B"]["ready"], "b_entry": entry_filters["B"], "entry_filters": entry_filters,
        "books": [short(cur), short(next_start)], "preview": previews, "cash": s["cash"], "amplitudes": amplitudes,
        "buy_entry_preview": {"amount": buy_amount, "match": buy_match},
        "second_exit_preview": {"floor": second_floor, "match": second_match} if rules["second_exit_enabled"] else None,
        "price_line": [(when, price) for when, price in stream if when >= cur],
        "btc": stream[-1] if stream else None,
        "btc_source": "chainlink" if oracle_live else "binance",
        "feed_key": bool(market_api.api_key()),
        "manual_settings": manual_settings(),
        "manual_orders": s.get("manual_orders", [])[-20:],
        "manual_rounds": {t: s["rounds"].get(f"M/{t}") for t in (cur, next_start)},
        "metrics": metrics | {"p95_ms": round(sorted(latencies)[int(.95*(len(latencies)-1))]*1000) if latencies else None},
        "execution": dict(counts), "rounds": list(s["rounds"].values())[-18:],
        "events": s["events"][-35:], "closed": closed_totals,
    }

def number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("请输入有效数字")
    return value

def parse_amplitude_window(data):
    count = data["amplitude_lookback"]
    up, down = (number(data[k]) for k in ("amplitude_up", "amplitude_down"))
    if type(count) is not int or not 1 <= count <= MAX_AMPLITUDE_LOOKBACK:
        raise ValueError(f"振幅观察轮数须为 1–{MAX_AMPLITUDE_LOOKBACK} 的整数")
    if min(up, down) < 0:
        raise ValueError("向上和向下振幅都请输入非负美元数")
    return dict(amplitude_lookback=count, amplitude_up=up, amplitude_down=down)


def parse_amplitude_rules(items, outcome):
    if not isinstance(items, (list, tuple)) or any(not isinstance(item, dict) for item in items):
        raise ValueError("振幅规则格式无效")
    return [parse_amplitude_window(item) | {outcome: number(item[outcome])} for item in items]


def parse_rules(data):
    amount, shares, low, high = (number(data[k]) for k in ("buy_amount", "sell_pct", "min_recovery", "max_recovery"))
    if not 1 <= amount or not 0 < shares <= 100 or not 0 < low <= high:
        raise ValueError("每侧至少 1U，卖出比例须在 0% 与 100% 之间，回收区间上限须不小于下限")
    if type(data["allow_over"]) is not bool or type(data["equal"]) is not bool:
        raise ValueError("入场模式或区间设置无效")
    current = strategy_rules(s)
    first_wait = number(data.get("first_exit_wait", current["first_exit_wait"]))
    if first_wait < 0:
        raise ValueError("第一侧确认等待须为非负秒数")
    second_enabled = data.get("second_exit_enabled", current["second_exit_enabled"])
    second_low = number(data.get("second_min_recovery", current["second_min_recovery"]))
    if type(second_enabled) is not bool:
        raise ValueError("第二侧回收规则开关无效")
    adaptive = parse_amplitude_rules(data.get("second_amplitude_rules", current["second_amplitude_rules"]), "min_recovery")
    buy_rules = parse_amplitude_rules(data.get("buy_amplitude_rules", current["buy_amplitude_rules"]), "buy_amount")
    if any(rule["buy_amount"] < 1 for rule in buy_rules):
        raise ValueError("买入振幅规则的每侧金额至少为 1U")
    floors = [second_low, *(rule["min_recovery"] for rule in adaptive)]
    if min(floors) < 0:
        raise ValueError("第二侧的回收下限须非负")
    return dict(buy_amount=amount, sell_pct=shares, min_recovery=low, max_recovery=high, allow_over=data["allow_over"],
                first_exit_wait=first_wait, second_exit_enabled=second_enabled, second_min_recovery=second_low, second_amplitude_rules=adaptive,
                buy_amplitude_rules=buy_rules)

def parse_entry_filter(data, group):
    lookback, minimum, require_all = data["lookback"], data["min_success"], data["require_all"]
    if type(lookback) is not int or type(minimum) is not int or not 0 <= minimum <= lookback or lookback < 1:
        raise ValueError("观察轮数须为正整数，双边完成轮数须在 0 和观察轮数之间")
    if type(require_all) is not bool:
        raise ValueError("结算记录设置无效")
    current = entry_rules(s, group)
    amp_enabled = data.get("amplitude_enabled", current["amplitude_enabled"])
    if type(amp_enabled) is not bool:
        raise ValueError("振幅筛选开关无效")
    window = parse_amplitude_window({k: data.get(k, current[k]) for k in ("amplitude_lookback", "amplitude_up", "amplitude_down")})
    return dict(lookback=lookback, min_success=minimum, require_all=require_all, amplitude_enabled=amp_enabled) | window

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def send(self,data,mime="application/json",status=200):
        body=data if isinstance(data,bytes) else json.dumps(data,ensure_ascii=False).encode()
        self.send_response(status);self.send_header("Content-Type",mime+"; charset=utf-8")
        self.send_header("Cache-Control","no-store");self.send_header("Content-Length",str(len(body)));self.end_headers()
        try:self.wfile.write(body)
        except (BrokenPipeError,ConnectionResetError,ConnectionAbortedError):pass
    def do_GET(self):
        if self.path in ("/", "/auto", "/manual"):self.send((ROOT/"panel.html").read_bytes(),"text/html")
        elif self.path=="/state":
            with lock:data=snapshot()
            self.send(data)
        elif self.path.partition("?")[0] == "/account":
            try:
                query = parse_qs(self.path.partition("?")[2], keep_blank_values=True, max_num_fields=3)
                group = query.get("group", [""])[0]
                section = query.get("section", ["values"])[0]
                before = int(query.get("before", [2**63 - 1])[0])
                if group not in GROUPS or not 0 < before <= 2**63 - 1:
                    raise ValueError("无效的账户或分页位置")
                with lock:
                    if section == "values":
                        data = {"values": account_values(group, settled_total(group)[1])}
                    else:
                        data = account_page(group, section, before)
                self.send(data)
            except ValueError:
                self.send({"message": "无效的账户记录请求"}, status=400)
            except sqlite3.Error:
                self.send({"message": "暂时无法读取账户记录，请重试"}, status=503)
        else:self.send({},status=404)
    def do_POST(self):
        if self.headers.get("Origin")!=f"http://127.0.0.1:{PORT}" or self.headers.get("X-Paper")!="1":
            self.send({},status=403);return
        now=market_time();cur=int(now)//300*300
        filter_paths = {f"/{group.lower()}-rules": group for group in FILTER_GROUPS}
        if self.path in ("/rules", "/manual-order", "/manual-settings", "/feed-key", "/auto-run", "/account-adjust") or self.path in filter_paths:
            try:
                length = int(self.headers.get("Content-Length", 0))
                if not 0 < length <= 4096:
                    raise ValueError("委托或规则参数无效")
                data = json.loads(self.rfile.read(length))
                if not isinstance(data, dict):
                    raise ValueError("委托或规则参数无效")
                if self.path == "/account-adjust":
                    with lock:
                        result, status = adjust_account(data.get("group"), data.get("changes"))
                    self.send(result, status=status)
                    return
                if self.path == "/manual-settings":
                    with lock:
                        update_manual_settings(data)
                    self.send({"message": "手动交易设置已保存"})
                    return
                if self.path == "/feed-key":
                    with key_lock:
                        market_api.install_key(data.get("key"))
                    self.send({"message": "API Key 已验证，正在连接官方盘口"})
                    return
                with lock:
                    if self.path == "/auto-run":
                        running = data.get("running")
                        if running is not False:
                            raise ValueError("请通过本机控制页启动交易程序")
                        request_stop(s, int(market_time()) // 300 * 300)
                        msg = "将在本轮完成后关闭交易程序"
                    elif self.path == "/rules":
                        rule = parse_rules(data)
                        if type(data["enabled"]) is not bool:
                            raise ValueError("自动开仓状态无效")
                        s["auto_rules"] = rule
                        s["equal_shares"] = data["equal"]
                        s["paused"] = not data["enabled"]
                        detail = f"每侧 {rule['buy_amount']:g}U · 卖 {rule['sell_pct']:g}% · 回收 {rule['min_recovery']:g}–{rule['max_recovery']:g}%"
                        if not rule["allow_over"]:
                            detail += f" · 第一侧区间确认 {rule['first_exit_wait']:g} 秒"
                        if rule["buy_amplitude_rules"]:
                            detail += f" · {len(rule['buy_amplitude_rules'])} 条买入振幅规则"
                        if rule["second_exit_enabled"]:
                            detail += f" · 第二侧默认下限 {rule['second_min_recovery']:g}% · {len(rule['second_amplitude_rules'])} 条振幅规则"
                        event(s, "设置", cur, "自动规则已更新", detail)
                        msg = "自动规则已生效"
                    elif self.path in filter_paths:
                        group = filter_paths[self.path]
                        rule = parse_entry_filter(data, group)
                        s[f"{group.lower()}_entry_rules"] = rule
                        detail = "要求每轮有结算记录" if rule["require_all"] else "按已有结算记录筛选"
                        if rule["amplitude_enabled"]:
                            detail += f" · 近 {rule['amplitude_lookback']} 轮每轮振幅 ↑${rule['amplitude_up']:g} / ↓${rule['amplitude_down']:g}"
                        event(s, group, cur, "入场规则已更新", f"观察 {rule['lookback']} 轮 · 至少双边完成 {rule['min_success']} 轮 · {detail}")
                        msg = f"{group} 入场规则已生效"
                    else:
                        start = data["start"]
                        if type(start) is not int or start not in (cur, cur+300):
                            raise ValueError("轮次已切换，请选定轮次后重试")
                        now = market_time()
                        if data.get("expected_current", int(now)//300*300) != int(now)//300*300:
                            raise ValueError("轮次已切换，请重新确认委托")
                        if now >= start + 300:
                            raise ValueError("轮次已切换，请选定轮次后重试")
                        if s.get("stop_round") is not None:
                            raise ValueError("正在处理当前轮，已停止接收新委托")
                        _, book = available_book(start, now)
                        if not book:
                            raise ValueError("本轮暂不可成交，请等待市场恢复")
                        side, action, amount = data["side"], data["action"], number(data["amount"])
                        if "quick_buy_slot" in data:
                            settings = manual_settings()
                            slot = data["quick_buy_slot"]
                            if (action != "buy" or not settings["one_tap_buy"] or type(slot) is not int
                                    or not 0 <= slot < len(settings["buy_presets"]) or amount != settings["buy_presets"][slot]):
                                raise ValueError("一键买入设置已变化，请核对后重试")
                        if "quick_sell_slot" in data:
                            settings = manual_settings()
                            slot = data["quick_sell_slot"]
                            if (action != "sell" or not settings["one_tap_sell"] or type(slot) is not int
                                    or not 0 <= slot < len(settings["sell_presets"])):
                                raise ValueError("一键卖出设置已变化，请核对后重试")
                            preset = settings["sell_presets"][slot]
                            position = s["rounds"].get(f"M/{start}")
                            leg = position["legs"].get(side) if position and position["status"] == "open" else None
                            held = max(0.0, leg["qty"] - leg["sold"]) if leg else 0.0
                            expected = (math.floor(held * preset["value"] / 100 * 1e8) / 1e8
                                        if preset["unit"] == "pct" else preset["value"])
                            if not leg or abs(amount - expected) > 1e-9:
                                raise ValueError("一键卖出份额已变化，请核对后重试")
                        if "recovery_pct" in data:
                            pct = manual_settings()["recovery_pct"]
                            position = s["rounds"].get(f"M/{start}")
                            leg = position["legs"].get(side) if position and position["status"] == "open" else None
                            if action != "sell" or number(data["recovery_pct"]) != pct or not leg:
                                raise ValueError("手动回收目标或持仓已变化，请核对后重试")
                            held = max(0.0, leg["qty"] - leg["sold"])
                            remaining = min(held, max(0.0, leg["qty"] * pct / 100 - leg["sold"]))
                            if abs(amount - remaining) > 1e-9:
                                raise ValueError("待卖份额已更新，请核对后重试")
                        error = submit_manual(s, start, side, action, amount, book, now)
                        if error:
                            raise ValueError(error)
                        msg = "手动模拟委托已提交"
                    save()
            except (KeyError, TypeError, OverflowError, ValueError) as exc:
                msg = str(exc) if isinstance(exc, ValueError) else "委托或规则参数无效"
                self.send({"message": msg}, status=400)
                return
            except PermissionError:
                self.send({"message":"本机无法写入行情配置"}, status=403)
                return
            except sqlite3.Error:
                if self.path not in ("/account-adjust", "/manual-settings"):
                    raise
                self.send({"message": "暂时无法保存，请重试"}, status=503)
                return
            except market_api.APIError as exc:
                message = {
                    401: "Predict.fun 拒绝认证，请检查 API Key",
                    403: "Predict.fun 行情接口拒绝访问，请稍后重试",
                    404: "Predict.fun 暂未提供 BTC 五分钟预测系列，请稍后重试",
                    429: "Predict.fun 行情接口限流，请稍后重试",
                }.get(exc.status, "Predict.fun 行情服务暂不可用，请稍后重试")
                self.send({"message": message}, status=exc.status if exc.status in (401, 403, 404, 429) else 502)
                return
            except OSError:
                self.send({"message":"暂时无法连接 Predict API 或保存配置"}, status=502)
                return
            self.send({"message": msg})
            return
        with lock:
            if s.get("stop_round") is not None:
                self.send({"message":"正在处理当前轮，已停止接收新委托"},status=409);return
            if self.path=="/pause":s["paused"]=not s["paused"];msg="自动开仓状态已更新"
            elif self.path=="/equal" or self.path=="/budget":
                s["equal_shares"]=self.path=="/equal"
                msg="后续双边委托已使用所选模式"
                event(s,"设置",cur,"入场模式","等份额" if s["equal_shares"] else "按每侧 1U 报价")
            elif self.path==f"/buy/{cur+300}":
                ok=pair(s,"M",cur+300,available_book(cur+300, now)[1],now);msg="已创建两笔虚拟委托" if ok else "已有仓位、余额不足或盘口未就绪"
            elif self.path in [f"/single/{t}/{side}" for t in (cur,cur+300) for side in SIDES]:
                _,_,t,side=self.path.split("/")
                ok=manual_buy(s,int(t),side,available_book(int(t), now)[1],now)
                msg="模拟买入委托已创建" if ok else "该侧已有委托、余额不足或盘口未就绪"
            elif self.path in [f"/market-sell/{cur}/{side}" for side in SIDES]:
                if not available_book(cur, now)[1]:
                    self.send({"message":"本轮暂不可成交，请等待市场恢复"},status=409);return
                side=self.path.split("/")[-1];r=s["rounds"].get(f"M/{cur}")
                if r and r["legs"][side]["qty"]>0 and r["legs"][side]["sell"]!="done":
                    r["legs"][side].update(armed=True,market_sell=True);msg="已请求按实时买盘卖出该侧 75%"
                else:msg="当前手动账户没有可卖份额"
            elif self.path in [f"/sell/{cur}/{side}" for side in SIDES]:
                if not available_book(cur, now)[1]:
                    self.send({"message":"本轮暂不可成交，请等待市场恢复"},status=409);return
                side=self.path.split("/")[-1];r=s["rounds"].get(f"M/{cur}")
                if r and r["legs"][side]["qty"]>0 and r["legs"][side]["sell"]!="done":
                    r["legs"][side]["armed"]=True;msg="已启用此侧的回本卖出条件"
                else:msg="当前手动账户没有可卖份额"
            else:self.send({"message":"轮次已变更，请刷新"},status=409);return
            save();self.send({"message":msg})

def watch_controller():
    os.read(sys.stdin.fileno(), 1)
    controller_closed.set()


if __name__=="__main__":
    if "--resume" in sys.argv:
        s.pop("stop_round", None)
        s.pop("trade_stopped", None)
        event(s, "设置", int(market_time()) // 300 * 300, "交易程序已启动", "自动与手动交易")
        save()
    worker = "--worker" in sys.argv
    http=ThreadingHTTPServer(("127.0.0.1",0 if worker else PORT),Handler)
    PORT=http.server_port
    threading.Thread(target=http.serve_forever,daemon=True).start()
    if worker:
        threading.Thread(target=watch_controller,daemon=True).start()
        print(PORT, flush=True)
    asyncio.run(engine())
