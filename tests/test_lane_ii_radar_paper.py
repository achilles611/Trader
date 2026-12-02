import concurrent.futures
import unittest

from src.lane_ii.radar_paper import ManualPaperDesk, PaperHold, SimulatedQuote


class PaperDeskTests(unittest.TestCase):
    def setUp(self):
        self.now = 100
        self.origin = "http://127.0.0.1:8350"
        self.owner = "a" * 40
        self.terms = {"intent_id": "click-1", "contract": "KXBTC15M-FIXTURE-00",
                      "side": "YES", "size": 3, "price": "0.5400", "quote_id": "book-1"}
        self.quote = SimulatedQuote(self.terms["contract"], "YES", "book-1", "0.5400", 5, 100, 109)
        self.quotes = [self.quote]
        self.desk = ManualPaperDesk(owner_token=self.owner, origin=self.origin,
                                    quote_reader=lambda *_: self.quotes, clock=lambda: self.now)
        self.addCleanup(self.desk.close)

    def call(self, phase, **changes):
        return self.desk.request(phase, origin=self.origin, owner_token=self.owner,
                                 payload={**self.terms, **changes})

    def test_both_steps_require_owner_and_same_origin(self):
        for phase in ("prepare", "confirm"):
            for origin, owner in ((self.origin, None), (self.origin, "viewer"),
                                  ("http://127.0.0.1:8351", self.owner), (None, self.owner)):
                with self.subTest(phase=phase, origin=origin), self.assertRaises(PaperHold) as exc:
                    self.desk.request(phase, owner_token=owner, origin=origin, payload=self.terms)
                self.assertEqual(exc.exception.status, 403)

    def test_invalid_owner_configuration_fails_closed(self):
        desk = ManualPaperDesk(owner_token="é" * 40, origin=self.origin)
        with self.assertRaisesRegex(PaperHold, "VERIFIED_OWNER_REQUIRED"):
            desk.request("prepare", owner_token=self.owner, origin=self.origin, payload=self.terms)

    def test_replay_denies_verified_owner_and_never_creates_ledger(self):
        desk = ManualPaperDesk(owner_token=self.owner, origin=self.origin)
        for phase in ("prepare", "confirm", "prepare"):
            with self.assertRaisesRegex(PaperHold, "REPLAY_HAS_NO_CURRENT_EXECUTABLE_QUOTE"):
                desk.request(phase, owner_token=self.owner, origin=self.origin, payload=self.terms)
        self.assertIsNone(desk._db)

    def test_expired_or_changed_quote_and_empty_or_ambiguous_quote(self):
        proof = self.call("prepare")["confirmation"]
        for quotes, reason in (([], "MISSING_OR_AMBIGUOUS_QUOTE"),
                               ([self.quote, self.quote], "MISSING_OR_AMBIGUOUS_QUOTE"),
                               ([SimulatedQuote(self.quote.contract, "YES", "book-2", "0.5500", 5, 100, 109)], "QUOTE_CHANGED")):
            self.quotes = quotes
            with self.subTest(reason=reason), self.assertRaisesRegex(PaperHold, reason):
                self.call("confirm", confirmation=proof)
        self.quotes = [self.quote]
        self.now = 110
        with self.assertRaisesRegex(PaperHold, "QUOTE_STALE_OR_CLOCK_INVALID"):
            self.call("confirm", confirmation=proof)

    def test_invalid_terms_and_insufficient_depth_are_rejected(self):
        for changes in ({"size": True}, {"price": "NaN"}, {"side": "SELL"}, {"order_type": "market"},
                        {"contract": "BTC"}, {"price": "1.00"}, {"size": -1}, {"size": 6}):
            with self.subTest(changes=changes), self.assertRaises(PaperHold):
                self.call("prepare", **changes)

    def test_confirm_binds_all_original_terms(self):
        proof = self.call("prepare")["confirmation"]
        for changes in ({"size": 2}, {"intent_id": "new"}, {"side": "NO"}, {"price": "0.5401"},
                        {"quote_id": "other"}, {"contract": "KXBTC15M-OTHER-00"}):
            with self.subTest(changes=changes), self.assertRaises(PaperHold):
                self.call("confirm", confirmation=proof, **changes)
        receipt = self.call("confirm", confirmation=proof)
        self.assertEqual(receipt["gross_cost"], "1.6200")
        self.assertEqual(receipt["mode"], "isolated_paper")
        self.assertEqual(receipt["terms"], self.terms)
        with self.assertRaisesRegex(PaperHold, "DUPLICATE_PAPER_FILL"):
            self.call("prepare", size=2, intent_id="changed-size")

    def test_parallel_double_click_creates_one_fill(self):
        proof = self.call("prepare")["confirmation"]
        with self.assertRaisesRegex(PaperHold, "DUPLICATE_PAPER_PREVIEW"):
            self.call("prepare", intent_id="other-click")
        def click(_):
            try:
                return self.call("confirm", confirmation=proof)["reason"]
            except PaperHold as exc:
                return exc.reason
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = sorted(pool.map(click, range(2)))
        self.assertEqual(outcomes, ["DUPLICATE_PAPER_FILL", "MANUALLY_CONFIRMED_SIMULATED_FILL"])
        self.assertEqual(self.desk._db.execute("SELECT count(*) FROM fills").fetchone()[0], 1)
        self.assertEqual(self.desk._db.execute("PRAGMA database_list").fetchone()[2], "")
