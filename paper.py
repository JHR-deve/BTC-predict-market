"""Local paper execution. No exchange trading client or credentials."""
import math
import time
from uuid import uuid4

SIDES = ("Up", "Down")
FILTER_GROUPS = ("B", "C")
AUTO_GROUPS = ("A", *FILTER_GROUPS)
GROUPS = (*AUTO_GROUPS, "M")
INITIAL_BALANCE = 100.0
DELAY = 0.75
FRESH = 3
DEFAULT_RULES = {
    "buy_amount": 1.0, "sell_pct": 75.0, "min_recovery": 100.0,
    "max_recovery": 100.0, "allow_over": True, "first_exit_wait": 5.0,
    "second_exit_enabled": False, "second_min_recovery": 90.0, "second_amplitude_rules": (), "buy_amplitude_rules": (),
}
MAX_AMPLITUDE_LOOKBACK = 999  # One spot candle request supports 1000 rows including the current round.
AMPLITUDE_DEFAULTS = {"amplitude_enabled": False, "amplitude_lookback": 3, "amplitude_up": 25.0, "amplitude_down": 25.0}
ENTRY_DEFAULTS = {
    "B": {"lookback": 3, "min_success": 2, "require_all": True},
    "C": {"lookback": 5, "min_success": 3, "require_all": True},
}

def initial():
    return {"cash":dict.fromkeys(GROUPS,INITIAL_BALANCE),"rounds":{},"events":[],"paused":False}

def event(s,group,start,kind,detail):
    s["events"].append([round(time.time(),3),group,start,kind,detail])

def request_stop(s, current):
    if s.get("stop_round") is not None:
        return
    s["stop_round"] = current
    for r in s["rounds"].values():
        if r["start"] <= current or r["status"] != "open":
            continue
        for side, leg in r["legs"].items():
            if leg["buy"] == "pending":
                leg["buy"] = "cancelled"
                event(s, r["group"], r["start"], "买入已撤销", side + " · 本轮结束后停机")
    for order in s.get("manual_orders", []):
        if order["start"] > current and order["status"] == "pending":
            order["status"] = "cancelled"
            event(s, "M", order["start"], "手动委托已撤销", order["side"])
    event(s, "设置", current, "本轮结束后停机", "当前轮继续处理 · 已停止接收新委托")

def stop_ready(s, now):
    current = s.get("stop_round")
    return current is not None and now >= current + 300 and not any(
        r["status"] == "open" and r["start"] == current for r in s["rounds"].values()
    )

def levels(book, side, buy):
    raw = book["asks" if (side=="Up") == buy else "bids"]
    rows = [(p if side=="Up" else round(1-p,8),q) for p,q in raw if 0<p<1 and q>0]
    return sorted(rows,reverse=not buy)

def sweep(rows,qty):
    left=qty
    total=0.
    for price,available in rows:
        done=min(left,available)
        total+=done*price
        left-=done
        if left<1e-9: break
    return qty-left,total

def fresh(book,now):
    return book and 0 <= now-book["ts"] <= FRESH and book["fee"] is not None

def buy_quote(book, side):
    asks = levels(book, side, True)
    if not asks:
        return None
    price, depth = asks[0]
    factor = 1 - book["fee"] * min(price, 1 - price) / price
    return price, depth, factor

def strategy_rules(s):
    rules = DEFAULT_RULES | s.get("auto_rules", {})
    rules.pop("second_max_recovery", None)
    return rules

def entry_rules(s, group):
    return ENTRY_DEFAULTS[group] | AMPLITUDE_DEFAULTS | s.get(f"{group.lower()}_entry_rules", {})


def amplitude_lookback(s):
    enabled = [rule["amplitude_lookback"] for group in FILTER_GROUPS
               if (rule := entry_rules(s, group))["amplitude_enabled"]]
    auto = strategy_rules(s)
    enabled.extend(rule["amplitude_lookback"] for rule in auto["buy_amplitude_rules"])
    if auto["second_exit_enabled"]:
        enabled.extend(rule["amplitude_lookback"] for rule in auto["second_amplitude_rules"])
    return max(3, max(enabled, default=0))


def matches_amplitude(values, rule):
    return values is not None and values[1] >= rule["amplitude_up"] and -values[0] >= rule["amplitude_down"]


def amplitude_filter(rules, latest, amplitudes):
    if not rules["amplitude_enabled"]:
        return None
    count = rules["amplitude_lookback"]
    checked = matched = 0
    entries = []
    for index in range(count):
        start = latest - index * 300
        values = amplitudes.get(start)
        row = {"start": start, "result": "missing"}
        if values is not None:
            low, high = values
            passed = matches_amplitude(values, rules)
            checked += 1
            matched += passed
            row.update(result="passed" if passed else "below", low=low, high=high)
        if index < 8:
            entries.append(row)
    return {"checked": checked, "matched": matched, "ready": matched == count, "entries": entries}


def entry_filter_status(s, next_start, group, amplitudes=None, archive=None):
    rules = entry_rules(s, group)
    # The most recent window here ended before the current pre-entry window.
    latest = next_start - 600
    earliest = latest - 300 * (rules["lookback"] - 1)
    settled = {}
    for r in s["rounds"].values():
        if r["group"] == "A" and r["status"] == "settled" and earliest <= r["start"] <= latest:
            settled[r["start"]] = all(leg["sell"] == "done" for leg in r["legs"].values())
    old_count, old_successes, old_entries = archive(earliest, latest) if archive else (0, 0, {})
    successes = sum(settled.values()) + old_successes
    settled_count = len(settled) + old_count
    missing = rules["lookback"] - settled_count
    entries = []
    for i in range(min(rules["lookback"], 8)):
        start = latest - i * 300
        if start in settled or start in old_entries:
            result = "success" if settled.get(start, old_entries.get(start)) else "missed"
        elif f"A/{start}" in s["rounds"]:
            result = "pending"
        else:
            result = "absent"
        entries.append({"start": start, "result": result})
    amplitude = amplitude_filter(rules, latest, amplitudes or {})
    return {
        "rules": rules, "successes": successes, "settled": settled_count,
        "ready": successes >= rules["min_success"] and (not rules["require_all"] or missing == 0)
                 and (amplitude is None or amplitude["ready"]),
        "amplitude": amplitude,
        "entries": entries,
    }

def can_open_pair(s, g, start):
    if s.get("stop_round") is not None:
        return False
    prior = s["rounds"].get(f"{g}/{start}")
    return prior is None or (prior["status"] == "open" and all(leg["buy"] == "cancelled" for leg in prior["legs"].values()))

def pair(s,g,start,book,now,amplitudes=None):
    key=f"{g}/{start}"
    if not can_open_pair(s, g, start):
        return False
    amount, match = adaptive_buy_amount(strategy_rules(s), start, amplitudes or {}) if g in AUTO_GROUPS else (1.0, None)
    if s["cash"][g]<2*amount or not fresh(book,now) or now>=start: return False
    # Match net shares after fee on each buy. Use displayed best-level capacity.
    quotes = [buy_quote(book, side) for side in SIDES]
    if any(quote is None for quote in quotes):
        return False
    capacities = [min(depth, amount / price) * factor for price, depth, factor in quotes]
    equal=s.get("equal_shares",True)
    target=min(capacities)
    if equal:
        if any(target * price / factor < 1 - 1e-9 for price, _, factor in quotes):
            return False
    elif any(price * depth < amount for price, depth, _ in quotes):
        return False
    s["rounds"][key]={"start":start,"group":g,"legs":{k:{"qty":0.,"cost":0.,"sold":0.,"cash":0.,"buy":"pending","sell":"idle"} for k in SIDES},"target":target,"at":now,"status":"open"}
    r=s["rounds"][key]
    r["equal_shares"]=equal
    r["buy_amount"] = amount
    if match is not None:
        r["buy_rule_match"] = match
    for k,cap in zip(SIDES,capacities):
        r["legs"][k]["target"]=target if equal else cap
    detail=f"目标各 {target:.5f} 份" if equal else "按每侧预算买入"
    reason = f" · 买入振幅规则 {match}" if match is not None else ""
    event(s,g,start,"双边买入委托",f"{detail}，每边最多 {amount:g}U{reason}")
    return True

def manual_buy(s,start,side,book,now):
    if now>=start+300 or s["cash"]["M"]<1 or not fresh(book,now):
        return False
    key=f"M/{start}"
    r=s["rounds"].get(key)
    if r and (r["status"]!="open" or r["legs"][side]["buy"]!="unused"):
        return False
    quote = buy_quote(book, side)
    if quote is None:return False
    p,depth,factor = quote
    if depth*p<1:return False
    target=factor/p
    if r is None:
        r={"group":"M","start":start,"status":"open","at":now,"target":0,
           "legs":{k:{"qty":0.,"cost":0.,"sold":0.,"cash":0.,"buy":"unused","sell":"idle"} for k in SIDES}}
        s["rounds"][key]=r
    r["legs"][side].update(buy="pending",at=now,target=target,expiry=start if now<start else start+300)
    event(s,"M",start,"手动买入委托",side)
    return True

def sell_quote(rows, shares, fee):
    qty, gross = sweep(rows, shares)
    return qty, gross - fee * min(gross, qty - gross)

def recovery_levels(rows, leg, fee, remaining, rules):
    needed = max(0, leg["cost"] * rules["min_recovery"] / 100 - leg["cash"])
    return [(price, qty) for price, qty in rows
            if (price - fee * min(price, 1-price)) * remaining >= needed - 1e-9]

def recovery_quote(rows, leg, fee, remaining, rules):
    eligible = recovery_levels(rows, leg, fee, remaining, rules)
    qty, cash = sell_quote(eligible, remaining, fee)
    total = leg["cash"] + cash
    if (rules.get("second_stage") or rules.get("confirm_first")) and total < leg["cost"] * rules["min_recovery"] / 100 - 1e-9:
        return 0, 0, False
    exceeds_max = total > leg["cost"] * rules["max_recovery"] / 100 + 1e-9
    blocked = not rules["allow_over"] and exceeds_max
    return (0, 0, True) if blocked else (qty, cash, False)


def first_completed_exit(position):
    if "first_exit_side" in position:
        return position["first_exit_side"]
    # Positions created before this setting can still identify a single completed sale.
    completed = [side for side, leg in position["legs"].items() if leg["sell"] == "done" and leg["sold"] > 0]
    return completed[0] if len(completed) == 1 else None


def first_amplitude_match(rules, latest, amplitudes):
    for index, rule in enumerate(rules, 1):
        starts = range(latest, latest - rule["amplitude_lookback"] * 300, -300)
        if all(matches_amplitude(amplitudes.get(start), rule) for start in starts):
            return rule, index
    return None, None


def adaptive_buy_amount(rules, next_start, amplitudes):
    # The round directly before entry is still open during the prebuy window.
    match, index = first_amplitude_match(rules["buy_amplitude_rules"], next_start - 600, amplitudes)
    return (match or rules)["buy_amount"], index


def adaptive_second_exit(rules, round_start, amplitudes):
    match, index = first_amplitude_match(rules["second_amplitude_rules"], round_start - 300, amplitudes)
    return (match["min_recovery"] if match else rules["second_min_recovery"]), index


def exit_rules(position, side, rules, amplitudes=None):
    if position["group"] in AUTO_GROUPS:
        first = first_completed_exit(position)
        if first is not None and first != side:
            floor, matched = rules["min_recovery"], None
            if rules["second_exit_enabled"]:
                floor, matched = adaptive_second_exit(rules, position["start"], amplitudes or {})
            return rules | {"min_recovery": floor, "allow_over": True, "second_stage": True, "second_match": matched}
        if first is None and not rules["allow_over"]:
            return rules | {"confirm_first": True}
    return rules

def preview_entry(book, now, equal, amount=1.0):
    if not fresh(book, now):
        return {"status": "waiting", "sides": {}}
    quotes = {side: buy_quote(book, side) for side in SIDES}
    # Show the independent budgets when equal sizing is blocked.
    sides = {}
    for side, quote in quotes.items():
        if quote is None:
            continue
        price, depth, factor = quote
        if price * depth >= amount:
            sides[side] = {"cost": amount, "shares": amount * factor / price}
    if any(quote is None for quote in quotes.values()):
        status = "no_quote"
    elif equal:
        target = min(min(depth, amount / price) * factor for price, depth, factor in quotes.values())
        costs = {side: target * price / factor for side, (price, _, factor) in quotes.items()}
        if min(costs.values()) < 1 - 1e-9:
            status = "depth" if any(price * depth < 1 for price, depth, _ in quotes.values()) else "different_price"
        else:
            status = "ready"
            sides = {side: {"cost": cost, "shares": target} for side, cost in costs.items()}
    elif len(sides) < len(SIDES):
        status = "depth"
    else:
        status = "ready"
    return {"status": status, "sides": sides}

def preview_exit(leg, side, book, now, rules=DEFAULT_RULES):
    target_shares = leg["qty"] * rules["sell_pct"] / 100
    remaining = max(0, target_shares - leg["sold"])
    result = {
        "target": remaining, "cost": leg["cost"], "received": leg["cash"],
        "sell": leg["sell"], "buy": leg["buy"], "held": leg["qty"] - leg["sold"],
        "recovery_target": leg["cost"] * rules["min_recovery"] / 100,
    }
    if rules.get("second_stage"):
        result.update(second_floor=rules["min_recovery"], second_match=rules["second_match"])
    if remaining <= 1e-8 or not fresh(book, now):
        return result
    rows = levels(book, side, False)
    qty, net = sell_quote(rows, remaining, book["fee"])
    eligible_qty, _, above_max = recovery_quote(rows, leg, book["fee"], remaining, rules)
    if rules.get("confirm_first") and eligible_qty > 1e-8:
        since = leg.get("exit_confirm", {}).get("since", now)
        result["confirm_remaining"] = max(0, rules["first_exit_wait"] - max(0, now - since))
    result.update(
        available=qty, net=net, eligible=eligible_qty,
        gap=max(0, result["recovery_target"] - leg["cash"] - net), above_max=above_max,
    )
    return result

def update_exit_wait(leg, rules, eligible, now):
    confirmation = leg.get("exit_confirm")
    if not rules.get("confirm_first") or rules["first_exit_wait"] == 0:
        return leg.pop("exit_confirm", None) is not None, False

    config = [rules[k] for k in ("sell_pct", "min_recovery", "max_recovery", "first_exit_wait")]
    if eligible and confirmation and confirmation["config"] == config and now >= confirmation["since"]:
        return False, now - confirmation["since"] < rules["first_exit_wait"]

    changed = leg.pop("exit_confirm", None) is not None
    if leg["sell"] == "pending":
        leg["sell"] = "idle"
        changed = True
    if eligible:
        leg["exit_confirm"] = {"since": now, "config": config}
        changed = True
    return changed, eligible


def step(s,r,book,now,manual=None,amplitudes=None):
    start,g=r["start"],r["group"]
    stop_round = s.get("stop_round")
    if stop_round is not None and start > stop_round:
        return False
    rules = strategy_rules(s) if g != "M" else DEFAULT_RULES
    if g in AUTO_GROUPS and "first_exit_side" not in r:
        r["first_exit_side"] = first_completed_exit(r)
        changed = True
    else:
        changed = False
    for side,leg in r["legs"].items():
        if leg["buy"]=="pending":
            placed=leg.get("at",r["at"])
            if now>=leg.get("expiry",start) or now-placed>8:
                leg["buy"]="expired"
                event(s,g,start,"买入超时",side);changed=True
            elif fresh(book,now) and book["ts"]>=placed+DELAY:
                quote = buy_quote(book, side)
                if quote:
                    p,available,factor = quote
                    target=leg.get("target",r["target"])
                    budget_order="expiry" in leg or not r.get("equal_shares",True)
                    amount = r.get("buy_amount", 1.0)
                    desired=amount/p if budget_order else target/factor
                    gross=min(desired,available,amount/p,s["cash"][g]/p)
                    cost=gross*p
                    leg.update(qty=gross*factor,cost=cost,buy="filled" if gross>=desired-1e-8 else "partial")
                    s["cash"][g]-=cost
                    event(s,g,start,"模拟买入",f"{side} {leg['qty']:.5f} 份 / {cost:.5f}U · {leg['buy']}")
                    changed=True
        if now>=start+300 and leg["sell"]=="pending":
            leg["sell"]="expired";event(s,g,start,"卖出到期",side);changed=True
        leg_rules = exit_rules(r,side,rules,amplitudes)
        if not start<=now<start+300 or not fresh(book,now) or not leg["qty"]:
            reset, _ = update_exit_wait(leg, leg_rules, False, now)
            changed |= reset
            continue
        remaining=leg["qty"]*rules["sell_pct"]/100-leg["sold"]
        if remaining <= 1e-8:
            changed |= leg.pop("exit_confirm", None) is not None
            if leg["sell"] != "done":
                leg["sell"] = "done"
                changed = True
            continue
        if leg["sell"] in ("done", "dust"):
            if remaining < .01:continue
            leg["sell"] = "idle"
            changed = True
        rows=levels(book,side,False)
        if g=="M" and leg.get("market_sell"):
            qty,cash=sell_quote(rows,remaining,book["fee"])
        else:
            qty,cash,_=recovery_quote(rows,leg,book["fee"],remaining,leg_rules)
        reset, waiting = update_exit_wait(leg, leg_rules, remaining >= .01 and qty > 1e-8, now)
        changed |= reset
        if waiting:
            continue
        if remaining<.01 and leg["sell"]=="idle":
            leg["sell"]="dust"
            event(s,g,start,"卖出不足最小量",side)
            changed=True
            continue
        if leg["sell"]=="dust":continue
        if leg["sell"]=="pending":
            if book["ts"]<leg["order_at"]+DELAY:continue
            if now-leg["order_at"]>8 or qty<1e-8:
                leg["sell"]="idle";event(s,g,start,"卖出未成交",side+" · 延迟后目标价失效");changed=True;continue
            leg["sold"]+=qty;leg["cash"]+=cash;s["cash"][g]+=cash
            leg["sell"]="done" if remaining-qty<1e-8 else "idle"
            if g in AUTO_GROUPS and leg["sell"] == "done" and not r.get("first_exit_side"):
                r["first_exit_side"] = side
            if leg["sell"] == "done":
                leg.pop("exit_confirm", None)
            event(s,g,start,"模拟卖出",f"{side} {qty:.5f} 份 / 净收 {cash:.5f}U · {leg['sell']}")
            changed=True
        elif qty>1e-8 and (g!="M" or side==manual or leg.get("armed")):
            leg.update(sell="pending",order_at=now)
            event(s,g,start,"卖出委托",side);changed=True
    return changed

def settle(s,r,up,source=None):
    if r["status"]!="open":return False
    payout=sum((leg["qty"]-leg["sold"])*(up if k=="Up" else 1-up) for k,leg in r["legs"].items())
    s["cash"][r["group"]]+=payout
    r.update(status="settled",result=up,pnl=payout+sum(l["cash"]-l["cost"] for l in r["legs"].values()))
    detail=f"兑付 {payout:.5f}U · 盈亏 {r['pnl']:+.5f}U"
    event(s,r["group"],r["start"],"结算",detail+(f" · {source}" if source else ""))
    return True

def submit_manual(s, start, side, action, amount, book, now):
    if s.get("stop_round") is not None:
        return "正在处理当前轮，已停止接收新委托"
    if now >= start + 300 or not fresh(book, now):
        return "行情未就绪或轮次已结束"
    if side not in SIDES or action not in ("buy", "sell") or not math.isfinite(amount):
        return "无效的委托参数"
    key = f"M/{start}"
    r = s["rounds"].get(key)
    leg = r["legs"][side] if r else None
    orders = s.setdefault("manual_orders", [])
    pending = [order for order in orders if order["status"] == "pending"]
    if any(order["start"] == start and order["side"] == side for order in pending):
        return "该方向已有待成交委托"
    if r and (r["status"] != "open" or leg["buy"] == "pending" or leg["sell"] == "pending"):
        return "该方向已有待处理委托或轮次已结算"
    if action == "buy":
        reserved = sum(order["amount"] for order in pending if order["action"] == "buy")
        if amount < 1 or amount > s["cash"]["M"] - reserved + 1e-9:
            return "买入金额至少为 1U，且不能超过可用余额"
    elif amount < .01 or not leg or amount > leg["qty"] - leg["sold"] + 1e-9:
        return "卖出量至少为 0.01 份，且不能超过持有份额"
    if not levels(book, side, action == "buy"):
        return "这一侧暂时没有可成交盘口"
    if r is None:
        r = {"group": "M", "start": start, "status": "open", "at": now, "target": 0,
             "legs": {k: {"qty": 0., "cost": 0., "sold": 0., "cash": 0., "buy": "unused", "sell": "idle"} for k in SIDES}}
        s["rounds"][key] = r
    r["legs"][side]["armed"] = False
    orders.append({"id": uuid4().hex, "start": start, "side": side, "action": action,
                   "amount": amount, "at": now, "status": "pending"})
    direction = "涨" if side == "Up" else "跌"
    units = "U" if action == "buy" else "份"
    event(s, "M", start, "手动买入委托" if action == "buy" else "手动卖出委托", f"{direction} · {amount:g} {units}")
    return None

def step_manual(s, order, book, now):
    if order["status"] != "pending":
        return False
    start, side = order["start"], order["side"]
    leg = s["rounds"][f"M/{start}"]["legs"][side]
    side_label = "涨" if side == "Up" else "跌"
    if now >= start + 300 or now - order["at"] > 8:
        order["status"] = "expired"
        event(s, "M", start, "手动委托超时", side_label)
        return True
    if not fresh(book, now) or book["ts"] < order["at"] + DELAY:
        return False
    buy = order["action"] == "buy"
    rows = levels(book, side, buy)
    if buy:
        budget = min(order["amount"], s["cash"]["M"])
        shares = spent = 0.
        for price, depth in rows:
            qty = min(depth, (budget - spent) / price)
            shares += qty
            spent += qty * price
            if budget - spent < 1e-9:
                break
        net = shares - book["fee"] * min(spent, shares - spent) * shares / spent if spent else 0.
        cost = spent
        complete = spent >= order["amount"] - 1e-8
        leg["qty"] += net
        leg["cost"] += cost
        if net > 0:leg["buy"] = "filled"
        s["cash"]["M"] -= cost
    else:
        net, cost = sell_quote(rows, min(order["amount"], leg["qty"] - leg["sold"]), book["fee"])
        complete = net >= order["amount"] - 1e-8
        leg["sold"] += net
        leg["cash"] += cost
        s["cash"]["M"] += cost
    status = "filled" if complete else "partial" if net > 1e-8 else "unfilled"
    order.update(status=status, shares=net, cash=cost)
    if net > 1e-8:
        event(s, "M", start, "模拟买入" if buy else "模拟卖出", f"{side_label} · {net:.4f} 份 · {cost:.4f} U")
    else:
        event(s, "M", start, "手动委托未成交", side_label)
    return True
