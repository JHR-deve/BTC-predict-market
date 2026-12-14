import importlib.util
import json
import sqlite3
import tempfile
import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import feed
import market_api
import settlement


class Sources(unittest.TestCase):
    def test_feed_settings_are_private_and_only_saved_after_validation(self):
        with tempfile.TemporaryDirectory() as home, patch.dict(os.environ, {"PREDICT_API_KEY": ""}):
            path = Path(home) / "config" / "predict-api-key"
            with patch.object(market_api, "KEY_FILE", path), patch.object(market_api, "get") as get:
                get.return_value = {"slug": market_api.SERIES}
                market_api.install_key("fixture")
                self.assertEqual(market_api.api_key(), "fixture")
                if os.name != "nt":
                    self.assertEqual(path.stat().st_mode & 0o077, 0)
                get.side_effect = market_api.APIError(401)
                with self.assertRaises(market_api.APIError):
                    market_api.install_key("invalid")
                self.assertEqual(market_api.api_key(), "fixture")
                self.assertEqual(list(path.parent.iterdir()), [path])
                with patch.dict(os.environ, {"PREDICT_API_KEY": "temporary"}):
                    self.assertEqual(market_api.api_key(), "temporary")
                    with self.assertRaises(ValueError):
                        market_api.install_key("other")


    def test_spot_round_ranges_match_the_six_round_boundaries(self):
        current = 12000
        with patch.object(feed.requests, "get") as get:
            get.return_value.json.return_value = [
                [11100000, "101", "109", "98"], [12000000, "111", "126", "107"],
                [10500000, "100", "102", "95"], [10800000, "101", "105", "99"],
                [10200000, "101", "200", "1"], [12300000, "111", "999", "1"],
                [11700000, "111", "NaN", "1"], [11400001, "111", "200", "1"],
            ]
            self.assertEqual(feed.spot_round_ranges(current), {10500: (95., 102.), 10800: (99., 105.),
                                                                   11100: (98., 109.), 12000: (107., 126.)})
            self.assertEqual(get.call_args.kwargs["params"], {
                "symbol": "BTCUSDT", "interval": "5m", "startTime": 10500000, "endTime": 12299999, "limit": 6,
            })

    def test_official_market_round_and_direction_are_checked(self):
        start = 1796964900
        response = {
            "slug": f"btc-updown-5m-{start}", "seriesSlug": "btc-updown-5m",
            "startsAt": "2026-12-11T04:55:00Z", "endsAt": "2026-12-11T05:00:00Z",
            "resolutionProvider": "CHAINLINK",
            "variantDetails": {"upDown": {"startPrice": 46718.325}},
            "markets": [{"id": 42, "feeRateBps": 200, "status": "REGISTERED", "tradingStatus": "OPEN",
                         "outcomes": [{"indexSet": 1, "name": "Up"}, {"indexSet": 2, "name": "Down"}]}],
        }
        with patch.object(market_api, "get", return_value=response):
            self.assertEqual(market_api.metadata(start, "fixture")["marketId"], 42)
            response["markets"][0]["outcomes"][0]["name"] = "Down"
            with self.assertRaises(ValueError):
                market_api.metadata(start, "fixture")

    def test_binary_flat_and_unresolved_on_chain_payouts(self):
        for denominator, up, down, expected in ((1, 1, 0, 1), (1, 0, 1, 0), (2, 1, 1, .5), (0, 0, 0, None)):
            with self.subTest(denominator=denominator, up=up):
                words = [0, 1, 2, 3, denominator, up, down]
                with (
                    patch.object(settlement, "conditional_tokens", return_value="0x1234"),
                    patch.object(settlement, "call", side_effect=map(settlement.word, words)),
                ):
                    self.assertEqual(settlement.round_payout(1796964900), expected)


class MarketPolling(unittest.IsolatedAsyncioTestCase):
    async def test_stream_respects_matching_halt_and_market_identity(self):
        start = 12000
        meta = {"marketId":42, "status":"REGISTERED", "tradingStatus":"OPEN"}
        stream = {"blocked":False, "last":0}
        messages = [
            ("predictTradingStatus/42", {"tradingStatus":"MATCHING_NOT_ENABLED"}),
            ("predictOrderbook/42", {"marketId":42}),
            ("heartbeat", 100),
            ("predictTradingStatus/42", {"tradingStatus":"OPEN"}),
            ("predictOrderbook/42", {"marketId":51}),
            ("predictOrderbook/42", {"marketId":42}),
        ]
        ws = AsyncMock()
        ws.recv.side_effect = lambda: json.dumps(dict(zip(("topic","data"), messages.pop(0))))
        status, publish = Mock(), Mock(return_value=True)
        with (
            patch.object(feed, "connect") as connect,
            patch.object(feed, "market_time", side_effect=lambda: start if messages else start+300),
            patch.object(feed.asyncio, "sleep"),
        ):
            connect.return_value.__aenter__.return_value = ws
            await feed.stream_books(start, "fixture", meta, publish, status, stream)
        publish.assert_called_once_with(start, meta, {"marketId":42})
        self.assertEqual([call.args[1] for call in status.call_args_list], ["matching_disabled","waiting_status"])
        self.assertEqual(json.loads(ws.send.await_args.args[0]), {"method":"heartbeat", "data":100})

    async def test_book_polling_waits_for_matching_to_reopen(self):
        states = iter(["OPEN", "MATCHING_NOT_ENABLED", "OPEN"])
        seen = []
        key = "fixture"

        def metadata(*_):
            return {"marketId": 42, "status": "REGISTERED", "tradingStatus": next(states)}

        def status(_, availability, meta=None):
            seen.append(availability)

        with (
            patch.object(feed.time, "time", return_value=12000),
            patch.object(market_api, "api_key", side_effect=lambda: key if len(seen) < 5 else ""),
            patch.object(market_api, "metadata", side_effect=metadata),
            patch.object(market_api, "get", return_value={"marketId": 42}) as get,
            patch.object(feed.asyncio, "sleep"),
        ):
            await feed.watch_api(12000, key, lambda *_: seen.append("book"), status)
        self.assertEqual(seen, ["open", "book", "matching_disabled", "open", "book", "waiting_status"])
        self.assertEqual(get.call_count, 2)

    def test_open_trading_status_cannot_override_a_paused_market(self):
        self.assertEqual(feed.market_availability({"status":"PAUSED", "tradingStatus":"OPEN"}), "closed")


class MarketExecution(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location("isolated_live", Path(__file__).with_name("live.py"))
        self.live = importlib.util.module_from_spec(spec)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        with patch.object(sqlite3, "connect", return_value=db):
            spec.loader.exec_module(self.live)
        self.meta = {"marketId": 42, "source": "api", "fee": .02}

    def test_archive_preserves_filter_results_and_running_totals(self):
        start = 150000
        s = self.live.s
        s["b_entry_rules"] = {"lookback": 500, "min_success": 1, "require_all": False}
        old = start - 300 * 450
        for t in (old, start-300):
            for g in ("A", "B", "C"):
                position = {"start": t, "group": g, "status": "settled", "pnl": .5,
                            "legs": {side: {"sell": "done"} for side in ("Up", "Down")}}
                s["rounds"][f"{g}/{t}"] = position
        for i in range(24):
            s["rounds"][f"M/{start + i * 300}"] = {"start": start + i * 300, "status": "open", "group": "M"}
        s["events"] = [[0, "行情", old, "test", ""] for _ in range(620)]
        expected = self.live.entry_filter_status(s, start, "B")
        with patch.object(self.live, "market_time", return_value=start):
            self.live.save()
        self.assertNotIn(f"A/{old}", s["rounds"])
        self.assertEqual(self.live.entry_filter_status(s, start, "B", archive=self.live.archived_entry_results), expected)
        self.assertEqual(s["archive_totals"]["A"], [1, .5])
        self.assertEqual(s["archive_counts"]["test"] + len(s["events"]), 620)
        self.assertEqual(self.live.db.execute("select count(*) from round_archive").fetchone()[0], 3)

    def test_account_adjustments_persist_without_rewriting_settlements(self):
        live = self.live
        live.s["archive_totals"] = {"B": [1, -2.5]}
        change = {"cash": {"before": "100.0000", "after": "120.0000"},
                  "pnl": {"before": "-2.5000", "after": "0.0000"}}
        self.assertEqual(live.adjust_account("B", change)[1], 200)
        self.assertEqual(live.adjust_account("B", change)[1], 409)
        self.assertEqual(live.s["cash"]["A"], 100.0)
        self.assertEqual(live.s["archive_totals"]["B"], [1, -2.5])
        self.assertEqual(live.snapshot()["closed"]["B"], [1, 0.0])
        saved = json.loads(live.db.execute("select payload from journal where id=1").fetchone()[0])
        self.assertEqual(saved["cash"]["B"], 120.0)
        self.assertEqual(saved["pnl_offsets"]["B"], 2.5)
        records = live.account_page("B", "adjustments", 2**63 - 1)["items"]
        self.assertEqual([record["changes"] for record in records], [{"cash": [100, 120], "pnl": [-2.5, 0]}])
        self.assertEqual(live.account_page("M", "adjustments", 2**63 - 1)["items"], [])
        with patch.object(live, "save", side_effect=sqlite3.OperationalError("disk error")):
            with self.assertRaises(sqlite3.OperationalError):
                live.adjust_account("B", {"cash": {"before": "120.0000", "after": "100.0000"}})
        self.assertEqual(live.s["cash"]["B"], 120.0)
        self.assertEqual(len(live.account_page("B", "adjustments", 2**63 - 1)["items"]), 1)

    def test_settlement_pagination_merges_journal_and_archive(self):
        live = self.live
        start = 150000
        rounds = [start - i * 300 for i in range(26)]
        for group in ("A", "C"):
            for index, t in enumerate(rounds):
                legs = {"Up": {"qty": 2, "sold": 1, "cash": .7, "cost": 1},
                        "Down": {"qty": 2, "sold": 0, "cash": 0, "cost": 1}}
                position = {"start": t, "group": group, "status": "settled", "pnl": -.3, "result": 1, "legs": legs}
                if index < 8:
                    live.s["rounds"][f"{group}/{t}"] = position
                else:
                    live.db.execute("insert into round_archive values (?,?,?,?,?)",
                                    (f"{group}/{t}", group, t, 0, live.packed(position)))
        first = live.account_page("C", "settlements", 2**63 - 1)
        second = live.account_page("C", "settlements", first["next"])
        self.assertEqual([row["start"] for row in first["items"]], rounds[:20])
        self.assertEqual([row["start"] for row in second["items"]], rounds[20:])
        self.assertIsNone(second["next"])
        self.assertEqual(first["items"][0], {"start": start, "up": 1, "pnl": -.3,
                                            "cost": 2, "proceeds": .7, "payout": 1})

    def test_manual_preferences_are_saved_separately_from_automatic_rules(self):
        live = self.live
        self.assertEqual(live.manual_settings()["recovery_pct"], 75)
        self.assertFalse(live.manual_settings()["one_tap_buy"])
        self.assertFalse(live.manual_settings()["one_tap_sell"])
        live.s["auto_rules"] = {"sell_pct": 90}
        live.update_manual_settings({"recovery_pct": 42.5})
        sells = [{"unit": "shares", "value": 1.25}, {"unit": "pct", "value": 33}, {"unit": "pct", "value": 100}]
        live.update_manual_settings({"buy_presets": [2, 6.5, 12], "sell_presets": sells, "one_tap_buy": True})
        live.update_manual_settings({"one_tap_sell": True})
        settings = live.snapshot()["manual_settings"]
        self.assertEqual(settings, {"recovery_pct": 42.5, "buy_presets": [2, 6.5, 12], "sell_presets": sells,
                                    "one_tap_buy": True, "one_tap_sell": True})
        self.assertEqual(live.strategy_rules(live.s)["sell_pct"], 90)
        journal = json.loads(live.db.execute("select payload from journal where id=1").fetchone()[0])
        self.assertEqual(journal["manual_settings"], settings)
        for invalid in ({"buy_presets": [1, 2]}, {"recovery_pct": 0}, {"recovery_pct": True},
                        {"one_tap_buy": 1}, {"one_tap_sell": "true"},
                        {"sell_presets": [*sells[:2], {"unit": "pct", "value": 101}]}):
            with self.assertRaises(ValueError):
                live.update_manual_settings(invalid)
        self.assertEqual(live.manual_settings(), settings)

    def quote(self, start, now, bid=.5, market=None):
        with patch.object(self.live.time, "time", return_value=now):
            self.live.publish(start, self.meta if market is None else market,
                              {"updateTimestampMs": now * 1000, "bids": [[bid, 100]], "asks": [[bid, 100]]})
        return self.live.available_book(start, now)[1]

    def status(self, start, now, availability):
        with patch.object(self.live.time, "time", return_value=now):
            self.live.publish_status(start, availability, self.meta)

    def test_rounds_gate_virtual_entry_and_exit_independently_and_recover(self):
        start = 12000
        now = start - 10
        s = self.live.s
        self.status(start, now, "matching_disabled")
        self.status(start - 300, now, "open")
        self.assertIsNotNone(self.quote(start - 300, now))
        self.assertFalse(self.live.pair(s, "A", start, self.quote(start, now), now))

        self.status(start, now + 1, "open")
        self.assertIsNone(self.live.available_book(start, now + 1)[1])
        self.assertTrue(self.live.pair(s, "A", start, self.quote(start, now + 1), now + 1))
        position = s["rounds"][f"A/{start}"]
        self.live.step(s, position, self.quote(start, now + 2), now + 2)
        self.assertGreater(position["legs"]["Up"]["qty"], 0)

        self.status(start, start, "open")
        self.live.step(s, position, self.quote(start, start, bid=.8), start)
        self.assertEqual(position["legs"]["Up"]["sell"], "pending")
        self.status(start, start + 1, "connection")
        self.live.step(s, position, self.quote(start, start + 1, bid=.8), start + 1)
        self.assertEqual(position["legs"]["Up"]["sold"], 0)
        self.status(start, start + 2, "open")
        self.live.step(s, position, self.quote(start, start + 2, bid=.8), start + 2)
        self.assertGreater(position["legs"]["Up"]["sold"], 0)

    def test_expired_status_and_quotes_for_another_market_cannot_trade(self):
        start = 12000
        self.status(start, start, "open")
        self.assertIsNone(self.quote(start, start, market=self.meta | {"marketId": 43}))
        self.assertIsNone(self.quote(start, start + 1, market=self.meta | {"source": "website"}))
        self.assertIsNone(self.quote(start, start + 5))

if __name__ == "__main__":
    unittest.main()
