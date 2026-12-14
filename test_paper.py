import json
import unittest

from paper import AUTO_GROUPS, adaptive_buy_amount, adaptive_second_exit, amplitude_lookback, entry_filter_status, exit_rules, initial, manual_buy, pair, preview_entry, preview_exit, request_stop, settle, step, step_manual, stop_ready, strategy_rules, submit_manual

START = 10000

def book(t,bid=.5,ask=.5,depth=100,fee=0):
    return {"ts":t,"bids":[[bid,depth]],"asks":[[ask,depth]],"fee":fee}

class Execution(unittest.TestCase):
    def setUp(self):
        self.s=initial()
        self.assertTrue(pair(self.s,"A",START,book(START-20),START-20))
        self.r=self.s["rounds"][f"A/{START}"]
        self.tick(-19)

    def tick(self,offset,**prices):
        t=START+offset
        return step(self.s,self.r,book(t,**prices),t)

    def test_shutdown_drains_current_round_and_cancels_future_orders(self):
        self.assertGreater(self.r["legs"]["Up"]["qty"], 0)
        now = START + 275
        upcoming = START + 300
        self.assertTrue(step(self.s, self.r, book(now, bid=.80, ask=.81), now))
        self.assertEqual(self.r["legs"]["Up"]["sell"], "pending")
        for group in AUTO_GROUPS:
            self.assertTrue(pair(self.s, group, upcoming, book(now), now))
        self.assertIsNone(submit_manual(self.s, START, "Up", "buy", 1, book(now), now))
        self.assertIsNone(submit_manual(self.s, upcoming, "Down", "buy", 1, book(now), now))

        request_stop(self.s, START)
        event_count = len(self.s["events"])
        request_stop(self.s, START)
        self.assertEqual(len(self.s["events"]), event_count)
        self.assertEqual(self.r["legs"]["Up"]["sell"], "pending")
        self.assertTrue(step(self.s, self.r, book(now + 1, bid=.8, ask=.81), now + 1))
        for group in AUTO_GROUPS:
            order = self.s["rounds"][f"{group}/{upcoming}"]
            self.assertTrue(all(leg["buy"] == "cancelled" for leg in order["legs"].values()))
            self.assertFalse(pair(self.s, group, upcoming, book(now + 1), now + 1))
        self.assertEqual(self.s["manual_orders"][1]["status"], "cancelled")
        self.assertIsNotNone(submit_manual(self.s, START, "Down", "buy", 1, book(now), now))
        self.assertTrue(step_manual(self.s, self.s["manual_orders"][0], book(now + 1), now + 1))
        self.assertFalse(stop_ready(self.s, upcoming))
        self.assertTrue(settle(self.s, self.r, 1))
        self.assertFalse(stop_ready(self.s, upcoming))
        self.assertTrue(settle(self.s, self.s["rounds"][f"M/{START}"], 1))
        self.assertFalse(stop_ready(self.s, upcoming - 1))
        self.assertTrue(stop_ready(self.s, upcoming))

        self.s.pop("stop_round")
        for group in AUTO_GROUPS:
            self.assertTrue(pair(self.s, group, upcoming, book(now + 2), now + 2))

    def test_two_independent_sells(self):
        for t in [2,3]:self.tick(t,bid=2/3,ask=.68)
        for t in [4,5]:self.tick(t,bid=.32,ask=1/3)
        self.assertAlmostEqual(self.s["cash"]["A"],100)
        settle(self.s,self.r,1)
        self.assertAlmostEqual(self.r["pnl"],.5)
        self.assertFalse(settle(self.s,self.r,1))

    def test_delayed_order_loses_quote(self):
        self.tick(2,bid=.8,ask=.81)
        self.tick(3)
        self.assertEqual(self.r["legs"]["Up"]["sold"],0)
        self.assertEqual(self.r["legs"]["Up"]["sell"],"idle")

    def test_partial_and_restart(self):
        self.tick(1,bid=.8,ask=.81,depth=.4)
        self.tick(2,bid=.8,ask=.81,depth=.4)
        self.assertAlmostEqual(self.r["legs"]["Up"]["sold"],.4)
        self.s=json.loads(json.dumps(self.s));self.r=self.s["rounds"][f"A/{START}"]
        for t in range(3,12):self.tick(t,bid=.8,ask=.81)
        self.assertAlmostEqual(self.r["legs"]["Up"]["sold"],1.5)
        self.assertFalse(pair(self.s,"A",START,book(START-10),START-10))

    def test_stale_and_expiry(self):
        self.assertFalse(pair(self.s,"M",START,book(START-8),START-1))
        pair(self.s,"M",START,book(START-1),START-1)
        r=self.s["rounds"][f"M/{START}"]
        step(self.s,r,None,START)
        self.assertEqual(r["legs"]["Up"]["buy"],"expired")
        step(self.s,self.r,book(START,bid=.9,ask=.91),START+4)
        self.assertEqual(self.r["legs"]["Up"]["sell"],"idle")

    def test_fee_and_one_side_loss(self):
        for t in [2,3]:self.tick(t,bid=.67,ask=.68,fee=.02)
        self.assertEqual(self.r["legs"]["Up"]["sold"],0)
        for t in [4,5]:self.tick(t,bid=.7,ask=.71,fee=.02)
        settle(self.s,self.r,1)
        self.assertLess(self.r["pnl"],0)

    def test_budget_and_equal_entry(self):
        s=initial()
        b=book(START-10,bid=.49,ask=.5,fee=.02)
        self.assertFalse(pair(s,"A",START,b,START-10))
        s["equal_shares"]=False
        self.assertTrue(pair(s,"A",START,b,START-10))
        r=s["rounds"][f"A/{START}"]
        step(s,r,book(START-9,bid=.49,ask=.5,fee=.02),START-9)
        self.assertAlmostEqual(s["cash"]["A"],98)
        self.assertNotEqual(r["legs"]["Up"]["qty"],r["legs"]["Down"]["qty"])

    def test_manual_single_pending_and_flat(self):
        self.assertTrue(manual_buy(self.s,START,"Up",book(START+1),START+1))
        self.assertFalse(manual_buy(self.s,START,"Up",book(START+1),START+1))
        r=self.s["rounds"][f"M/{START}"]
        step(self.s,r,book(START+2),START+2)
        self.assertAlmostEqual(r["legs"]["Up"]["qty"],2)
        self.assertEqual(r["legs"]["Down"]["qty"],0)
        settle(self.s,r,.5)
        self.assertAlmostEqual(self.s["cash"]["M"],100)

    def test_preview_calculates_shares_and_flags_blocked_pair(self):
        b = book(START, bid=.5, ask=.51, fee=.02)
        preview = preview_entry(b, START, True)
        self.assertEqual(preview["status"], "different_price")
        self.assertAlmostEqual(preview["sides"]["Up"]["shares"], (1 - .02 * .49 / .51) / .51)
        self.assertAlmostEqual(preview["sides"]["Down"]["shares"], 1.96)
        self.assertEqual(preview_entry(b, START, False)["status"], "ready")
        self.assertEqual(preview_entry(b, START+4, False), {"status": "waiting", "sides": {}})

    def test_exit_preview_uses_remaining_quantity_and_depth(self):
        leg = self.r["legs"]["Up"]
        leg.update(sold=.5, cash=.4)
        b = book(START, bid=.7, ask=.71, depth=.4, fee=.02)
        preview = preview_exit(leg, "Up", b, START)
        self.assertAlmostEqual(preview["target"], 1)
        self.assertAlmostEqual(preview["available"], .4)
        self.assertAlmostEqual(preview["net"], .2776)
        self.assertAlmostEqual(preview["gap"], .3224)
        self.assertNotIn("net", preview_exit(leg, "Up", b, START+4))

    def test_auto_rule_update_uses_new_sell_size_and_strict_range(self):
        self.s["auto_rules"] = {"sell_pct":100, "min_recovery":90, "max_recovery":100, "allow_over":False, "first_exit_wait":0}
        for t in [2,3]:self.tick(t,bid=.75,ask=.76)
        self.assertEqual(self.r["legs"]["Up"]["sold"], 0)
        for t in [4,5]:self.tick(t,bid=.48,ask=.49)
        self.assertEqual(self.r["legs"]["Up"]["sold"], 2)
        self.assertAlmostEqual(self.r["legs"]["Up"]["cash"], .96)

    def test_first_side_restarts_wait_after_crossing_the_upper_threshold(self):
        self.s["auto_rules"] = {"min_recovery":90, "max_recovery":100, "allow_over":False, "first_exit_wait":3}
        leg = self.r["legs"]["Up"]
        self.tick(1, bid=.62, ask=.63)
        self.assertEqual(leg["sell"], "idle")
        self.tick(2, bid=.72, ask=.73)
        self.assertNotIn("exit_confirm", leg)
        self.tick(3, bid=.63, ask=.64)
        self.tick(5, bid=.64, ask=.65)
        self.assertEqual(leg["sell"], "idle")
        rules = exit_rules(self.r, "Up", strategy_rules(self.s))
        self.assertEqual(preview_exit(leg, "Up", book(START+5, .64, .65), START+5, rules)["confirm_remaining"], 1)
        self.tick(6, bid=.64, ask=.65)
        self.assertEqual(leg["sell"], "pending")
        self.tick(7, bid=.72, ask=.73)
        self.assertEqual(leg["sell"], "idle")
        self.assertEqual(leg["sold"], 0)
        self.tick(8, bid=.64, ask=.65)
        self.assertEqual(leg["exit_confirm"]["since"], START+8)
        self.tick(11, bid=.64, ask=.65)
        self.tick(12, bid=.64, ask=.65)
        self.assertAlmostEqual(leg["cash"], .96)

    def test_first_side_requires_consecutive_eligible_quotes(self):
        self.s["auto_rules"] = {"min_recovery":90, "max_recovery":100, "allow_over":False, "first_exit_wait":3}
        leg = self.r["legs"]["Up"]
        self.tick(1, bid=.63, ask=.64)
        self.tick(2, bid=.50, ask=.51)
        self.tick(3, bid=.63, ask=.64)
        self.assertEqual(leg["exit_confirm"]["since"], START+3)
        step(self.s, self.r, None, START+4)
        self.assertNotIn("exit_confirm", leg)
        self.tick(7, bid=.63, ask=.64, depth=.5)
        self.assertNotIn("exit_confirm", leg)
        self.tick(8, bid=.63, ask=.64)
        self.assertEqual(leg["exit_confirm"]["since"], START+8)

    def test_second_side_sells_above_main_cap_without_waiting(self):
        for first, first_quote, above_cap, custom in (
            ("Up", (.64, .68), (.22, .23), True),
            ("Down", (.32, .36), (.77, .78), False),
        ):
            with self.subTest(first=first):
                second = "Down" if first == "Up" else "Up"
                s = initial()
                s["auto_rules"] = {"min_recovery": 90, "max_recovery": 100, "allow_over": False,
                                   "first_exit_wait": 3, "second_exit_enabled": custom, "second_min_recovery": 50}
                pair(s, "A", START, book(START - 5), START - 5)
                position = s["rounds"][f"A/{START}"]
                step(s, position, book(START - 4), START - 4)
                def tick(offset, prices, depth=100):
                    step(s, position, book(START + offset, bid=prices[0], ask=prices[1], depth=depth), START + offset)
                tick(1, first_quote)
                self.assertIsNone(position["first_exit_side"])
                self.assertEqual(position["legs"][second]["sell"], "idle")
                tick(4, first_quote)
                tick(5, first_quote)
                self.assertEqual(position["first_exit_side"], first)
                self.assertEqual(position["legs"][second]["sell"], "idle")
                rules = exit_rules(position, second, strategy_rules(s))
                self.assertTrue(rules["allow_over"])
                preview = preview_exit(position["legs"][second], second, book(START + 6, *above_cap), START + 6, rules)
                self.assertEqual(preview["second_floor"], 50 if custom else 90)
                self.assertFalse(preview["above_max"])
                tick(6, above_cap, depth=.5)
                self.assertEqual(position["legs"][second]["sell"], "idle")
                tick(7, above_cap)
                self.assertEqual(position["legs"][second]["sell"], "pending")
                tick(8, above_cap)
                self.assertGreater(position["legs"][second]["cash"], 1)
                self.assertEqual(position["legs"][second]["sell"], "done")

    def test_partial_first_sale_does_not_activate_second_side(self):
        self.s["auto_rules"] = {"second_exit_enabled": True, "second_min_recovery": 20}
        self.tick(1, bid=.70, ask=.75, depth=.5)
        self.tick(2, bid=.70, ask=.75, depth=.5)
        self.assertGreater(self.r["legs"]["Up"]["sold"], 0)
        self.assertEqual(self.r["legs"]["Down"]["sell"], "idle")
        self.assertIsNone(self.r["first_exit_side"])

    def test_second_side_adapts_to_ordered_amplitude_rules(self):
        self.s["auto_rules"] = {"min_recovery": 90, "second_exit_enabled": True, "second_min_recovery": 80,
                                "second_amplitude_rules": [
                                    {"amplitude_lookback": 4, "amplitude_up": 30, "amplitude_down": 20, "min_recovery": 40},
                                    {"amplitude_lookback": 1, "amplitude_up": 10, "amplitude_down": 10, "min_recovery": 60},
                                ]}
        self.assertEqual(amplitude_lookback(self.s), 4)
        rules = strategy_rules(self.s)
        history = {START: (-200, 200), START - 300: (-20, 30)}
        self.assertEqual(adaptive_second_exit(rules, START, history), (60, 2))
        self.assertEqual(adaptive_second_exit(rules, START, {START: (-200, 200)}), (80, None))
        history.update({START - i * 300: (-20, 30) for i in (2, 3, 4)})
        self.assertEqual(adaptive_second_exit(rules, START, history), (40, 1))
        for t in (1, 2, 3):
            step(self.s, self.r, book(START+t, bid=.70, ask=.71), START+t, amplitudes=history)
        self.assertEqual(self.r["first_exit_side"], "Up")
        self.assertAlmostEqual(self.r["legs"]["Down"]["cash"], .435)

    def test_auto_budget_change_applies_to_new_orders(self):
        s = initial()
        s["auto_rules"] = {"buy_amount": 2}
        b = book(START-10, bid=.49, ask=.50)
        preview = preview_entry(b, START-10, True, 2)
        self.assertEqual(preview["status"], "ready")
        self.assertTrue(pair(s, "A", START, b, START-10))
        s["auto_rules"]["buy_amount"] = 5
        r = s["rounds"][f"A/{START}"]
        step(s, r, book(START-9, bid=.49, ask=.50), START-9)
        for side, leg in r["legs"].items():
            self.assertAlmostEqual(leg["cost"], preview["sides"][side]["cost"])
            self.assertAlmostEqual(leg["qty"], preview["sides"][side]["shares"])

    def test_adaptive_buy_uses_completed_rounds_and_locks_first_matching_budget(self):
        s = initial()
        s["equal_shares"] = False
        s["auto_rules"] = {"buy_amount": 1.5, "buy_amplitude_rules": [
            {"amplitude_lookback": 4, "amplitude_up": 25, "amplitude_down": 25, "buy_amount": 3},
            {"amplitude_lookback": 1, "amplitude_up": 20, "amplitude_down": 20, "buy_amount": 2},
        ]}
        rules = strategy_rules(s)
        self.assertEqual(amplitude_lookback(s), 4)
        source = {START - 300: (-100, 100), START - 600: (-19, 28)}
        self.assertEqual(adaptive_buy_amount(rules, START, source), (1.5, None))
        source[START - 600] = (-25, 25)
        self.assertEqual(adaptive_buy_amount(rules, START, source), (2, 2))
        source.update({START - offset: (-25, 25) for offset in (900, 1200, 1500)})
        self.assertEqual(adaptive_buy_amount(rules, START, source), (3, 1))
        for group in (*AUTO_GROUPS, "M"):
            self.assertTrue(pair(s, group, START, book(START-5), START-5, amplitudes=source))
        s["auto_rules"]["buy_amplitude_rules"][0]["buy_amount"] = 9
        for group in (*AUTO_GROUPS, "M"):
            position = s["rounds"][f"{group}/{START}"]
            step(s, position, book(START-4), START-4)
            expected = 1 if group == "M" else 3
            self.assertEqual(position["buy_amount"], expected)
            self.assertEqual(position.get("buy_rule_match"), None if group == "M" else 1)
            self.assertEqual(s["cash"][group], 100 - 2 * expected)

    def test_manual_orders_reserve_balance_and_sell_explicit_quantity(self):
        s = initial()
        s["cash"]["M"] = 6
        b = book(START)
        self.assertIsNone(submit_manual(s, START, "Up", "buy", 5, b, START))
        self.assertIsNotNone(submit_manual(s, START, "Down", "buy", 2, b, START))
        buy = s["manual_orders"][0]
        self.assertTrue(step_manual(s, buy, book(START+1), START+1))
        self.assertFalse(step_manual(s, buy, book(START+1), START+1))
        self.assertIsNotNone(submit_manual(s, START, "Up", "sell", 11, book(START+1), START+1))
        self.assertIsNone(submit_manual(s, START, "Up", "sell", 2.5, book(START+1), START+1))
        sale = s["manual_orders"][-1]
        self.assertTrue(step_manual(s, sale, book(START+2,bid=.6,ask=.61), START+2))
        self.assertAlmostEqual(sale["shares"], 2.5)
        self.assertAlmostEqual(s["cash"]["M"], 2.5)
        self.assertAlmostEqual(s["rounds"][f"M/{START}"]["legs"]["Up"]["qty"], 10)

    def test_stress(self):
        for i in range(1000):
            s=initial();pair(s,"A",START,book(START-20),START-20)
            r=s["rounds"][f"A/{START}"]
            step(s,r,book(START-19),START-19)
            for sec in range(1,20):
                price=.75 if (sec+i)%8<4 else .2
                b=book(START+sec,bid=price,ask=price+.01,depth=.6)
                step(s,r,b,START+sec)
                step(s,r,b,START+sec)
            for leg in r["legs"].values():
                self.assertLessEqual(leg["sold"],leg["qty"]*.75+1e-8)
            settle(s,r,i%2)
            self.assertAlmostEqual(s["cash"]["A"],100+r["pnl"])

class EntryFilters(unittest.TestCase):
    def test_amplitude_requires_both_directions_each_round_and_keeps_original_gate(self):
        s = initial()
        s["b_entry_rules"] = {"lookback": 2, "min_success": 0, "require_all": False, "amplitude_enabled": True,
                              "amplitude_lookback": 2, "amplitude_up": 30, "amplitude_down": 20}
        nxt = 12000
        sample = {nxt - 300: (-100, 100), nxt - 600: (-20, 30)}
        check = entry_filter_status(s, nxt, "B", sample)
        self.assertFalse(check["ready"])
        self.assertEqual([r["result"] for r in check["amplitude"]["entries"]], ["passed", "missing"])
        sample[nxt - 900] = (-19, 80)
        self.assertFalse(entry_filter_status(s, nxt, "B", sample)["ready"])
        sample[nxt - 900] = (-21, 32)
        self.assertTrue(entry_filter_status(s, nxt, "B", sample)["ready"])
        self.assertIsNone(entry_filter_status(s, nxt, "C", sample)["amplitude"])
        s["b_entry_rules"]["require_all"] = True
        check = entry_filter_status(s, nxt, "B", sample)
        self.assertTrue(check["amplitude"]["ready"])
        self.assertFalse(check["ready"])

    def test_default_window_excludes_active_and_unsettled_rounds(self):
        s = initial()
        next_start = 12000
        for offset, status, ups, downs in (
            (300, "settled", "done", "done"),
            (600, "settled", "done", "done"),
            (900, "open", "done", "done"),
            (1200, "settled", "done", "idle"),
        ):
            start = next_start - offset
            s["rounds"][f"A/{start}"] = {"group": "A", "start": start, "status": status,
                                        "legs": {"Up": {"sell": ups}, "Down": {"sell": downs}}}
        check = entry_filter_status(s, next_start, "B")
        self.assertEqual((check["successes"], check["settled"], check["ready"]), (1, 2, False))
        self.assertEqual([e["result"] for e in check["entries"]], ["success", "pending", "missed"])
        s["rounds"][f"A/{next_start-900}"]["status"] = "settled"
        self.assertTrue(entry_filter_status(s, next_start, "B")["ready"])

    def test_custom_threshold_and_required_settlements(self):
        s = initial()
        s["b_entry_rules"] = {"lookback": 5, "min_success": 0, "require_all": True}
        self.assertFalse(entry_filter_status(s, 12000, "B")["ready"])
        s["b_entry_rules"]["require_all"] = False
        self.assertTrue(entry_filter_status(s, 12000, "B")["ready"])
        s["b_entry_rules"]["min_success"] = 1
        self.assertFalse(entry_filter_status(s, 12000, "B")["ready"])

    def test_c_has_separate_defaults_filter_and_balance(self):
        s = initial()
        for offset in (600, 900, 1200):
            start = START - offset
            s["rounds"][f"A/{start}"] = {
                "group": "A", "start": start, "status": "settled",
                "legs": {"Up": {"sell": "done"}, "Down": {"sell": "done"}},
            }
        self.assertEqual(s["cash"]["C"], 100)
        self.assertTrue(entry_filter_status(s, START, "B")["ready"])
        self.assertFalse(entry_filter_status(s, START, "C")["ready"])
        s["c_entry_rules"] = {"lookback": 1, "min_success": 1, "require_all": True}
        self.assertTrue(entry_filter_status(s, START, "C")["ready"])
        self.assertEqual(entry_filter_status(s, START, "B")["rules"]["lookback"], 3)
        self.assertTrue(pair(s, "C", START, book(START-20), START-20))
        step(s, s["rounds"][f"C/{START}"], book(START-19), START-19)
        self.assertAlmostEqual(s["cash"]["C"], 98)
        self.assertAlmostEqual(s["cash"]["B"], 100)

if __name__=="__main__":unittest.main()
