"""Regression coverage for the Lane II replay read model."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from src.lane_ii.radar import bound_bytes, cohort_activity, kalshi_market, radar_snapshot


def receipt(quote="0.4400"):
    return {
        "counts": {"order_calls": 0}, "ticker": "KXBTC15M-FIXTURE-00", "paper": {"policy": {"mode": "LOCAL_PAPER"}},
        "last_evaluation": {
            "ticker": "KXBTC15M-FIXTURE-00", "synthetic": False, "signal": "WATCH", "reason": "WARMUP",
            "phase": "OBSERVING", "observation_samples": 2, "evaluated_at": "2026-01-01T00:01:02Z",
            "quote": {"yes_ask": quote}, "book_fetch": {"received_at": "2026-01-01T00:01:01Z"},
        }
    }


class ReplayTests(unittest.TestCase):
    def test_empty_root_returns_unavailable_venues_and_held_controls(self):
        with tempfile.TemporaryDirectory() as name:
            result = radar_snapshot(name)
        self.assertEqual(result["mode"], "replay")
        self.assertTrue(all(s["status"] == "unavailable" for s in result["sources"]))
        self.assertEqual((result["wallets"], result["markets"], result["activity"]), ([], [], []))
        self.assertFalse(result["controls"]["enabled"])

    def test_mismatched_or_large_file_denied(self):
        with tempfile.TemporaryDirectory() as name:
            path = Path(name) / "record"
            path.write_bytes(b"altered")
            with self.assertRaises(ValueError):
                bound_bytes(path, "0" * 64, 256)
            with self.assertRaises(ValueError):
                bound_bytes(path, "0" * 64, 3)

    def test_read_price_is_historical_even_when_original_feed_reported_current(self):
        doc = receipt()
        doc["last_evaluation"]["quote_current"] = True
        doc["last_evaluation"]["close_time"] = "2026-01-01T02:15:00+02:00"
        doc["period_policy"] = {"mode": "FIXTURE_POLICY"}
        market, activity = kalshi_market(doc, "labeled-test-fixture")
        self.assertFalse(market["eligible"])
        self.assertIn("01 Jan 2026, 00:15 UTC close", market["title"])
        self.assertEqual([i["scope"] for i in market["indicators"]], ["terminal", "terminal", "run"])
        self.assertEqual((market["quote"], market["quote_state"], market["quote_kind"]),
                         ("0.4400", "stale", "Observed YES ask"))
        self.assertEqual(activity[0]["at"], doc["last_evaluation"]["evaluated_at"])

    def test_missing_timestamp_or_invalid_price_never_gives_executable_quote(self):
        for value in (None, "NaN", "Infinity", 0, 1, True):
            with self.subTest(value=value):
                m, _ = kalshi_market(receipt(value), "fixture")
                self.assertEqual((m["quote"], m["quote_at"], m["quote_state"]), (None, None, "missing"))
        doc = receipt()
        doc["last_evaluation"].pop("book_fetch")
        self.assertEqual(kalshi_market(doc, "fixture")[0]["quote_state"], "missing")

    def test_receipts_require_exact_contract_and_paper_provenance(self):
        for field, new in (("ticker", "KXBTC15M-OTHER-00"), ("synthetic", True)):
            doc = receipt()
            doc["last_evaluation"][field] = new
            with self.subTest(field=field), self.assertRaises(ValueError):
                kalshi_market(doc, "fixture")
        doc = receipt()
        doc["counts"]["order_calls"] = 1
        with self.assertRaises(ValueError):
            kalshi_market(doc, "fixture")

    def test_bound_wallet_activity_preserves_baseline_and_observed_time(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE signals (wallet, side, slug, leader_price, first_seen, intent);
            CREATE TABLE decisions (wallet, at, status, reason, intent, sleeve);
            INSERT INTO signals VALUES ('known', 'BUY', 'fixture-market', 0.25, 10, 'event-1');
            INSERT INTO signals VALUES ('outsider', 'BUY', 'outside', 0.9, 20, 'event-2');
            INSERT INTO decisions VALUES ('known', 15, 'SKIPPED', 'BOOK_INVALID_OR_STALE', 'event-1', 'price2_5s');
            INSERT INTO decisions VALUES ('known', 30, 'FILLED', 'OTHER_ALTERNATIVE', 'event-1', 'uncapped_30s');
        """)
        events = cohort_activity(db, [{"id": "known"}])
        self.assertEqual([e["kind"] for e in events], ["Source observation", "Paper rejection"])
        self.assertEqual(events[1]["at"], "1970-01-01T00:00:15Z")
        self.assertIn("BOOK_INVALID_OR_STALE", events[1]["detail"])
        self.assertNotIn("outsider", json.dumps(events))
