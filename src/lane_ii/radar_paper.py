"""Two-step manual paper fills. The only fill sink is a private SQLite simulator."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hmac
import json
import math
import re
import secrets
import sqlite3
import threading
import time


class PaperHold(ValueError):
    def __init__(self, reason, status=409):
        super().__init__(reason)
        self.reason = reason
        self.status = status


@dataclass(frozen=True)
class SimulatedQuote:
    """Supplied by the trusted local simulator, never parsed from a browser body."""
    contract: str
    side: str
    quote_id: str
    price: str
    available: int
    observed_at: float
    expires_at: float


class ManualPaperDesk:
    """A process-isolated simulator. The deployed replay console supplies no quotes."""
    def __init__(self, *, owner_token=None, origin=None, quote_reader=None, clock=time.time):
        self._owner = owner_token
        self._origin = origin
        self._quote_reader = quote_reader
        self._clock = clock
        self._lock = threading.Lock()
        self._db = None
        if quote_reader is not None:
            # Never open an operator-supplied path, trading engine, or venue ledger.
            self._db = sqlite3.connect(":memory:", check_same_thread=False)
            self._db.executescript("""
                CREATE TABLE challenges (token TEXT PRIMARY KEY, intent TEXT UNIQUE,
                    exact TEXT UNIQUE, expires REAL NOT NULL);
                CREATE TABLE fills (receipt TEXT PRIMARY KEY, intent TEXT UNIQUE,
                    exact TEXT UNIQUE, book TEXT UNIQUE, filled_at REAL NOT NULL, gross_cost TEXT NOT NULL);
            """)

    def close(self):
        if self._db is not None:
            self._db.close()

    def request(self, phase, *, owner_token, origin, payload):
        if (not isinstance(self._owner, str) or not self._owner.isascii() or len(self._owner) < 32
                or not isinstance(owner_token, str) or not owner_token.isascii()
                or not hmac.compare_digest(owner_token, self._owner)):
            raise PaperHold("VERIFIED_OWNER_REQUIRED", 403)
        if not self._origin or self._origin != origin:
            raise PaperHold("EXACT_SAME_ORIGIN_REQUIRED", 403)
        if self._db is None:
            raise PaperHold("REPLAY_HAS_NO_CURRENT_EXECUTABLE_QUOTE")
        if phase not in {"prepare", "confirm"} or not isinstance(payload, dict):
            raise PaperHold("INVALID_PAPER_REQUEST", 400)
        fields = {"intent_id", "contract", "side", "size", "price", "quote_id"}
        if phase == "confirm":
            fields.add("confirmation")
        if set(payload) != fields:
            raise PaperHold("EXACT_PAPER_TERMS_REQUIRED", 400)
        if (type(payload["size"]) is not int or not 1 <= payload["size"] <= 100_000
                or payload["side"] not in ("YES", "NO")
                or not isinstance(payload["price"], str)
                or not re.fullmatch(r"0\.[0-9]{1,4}", payload["price"])
                or Decimal(payload["price"]) <= 0
                or not isinstance(payload["contract"], str)
                or not re.fullmatch(r"KXBTC15M-[A-Z0-9]{1,30}-[A-Z0-9]{1,10}", payload["contract"])
                or any(not isinstance(payload[key], str)
                       or not re.fullmatch(r"[A-Za-z0-9._:-]{1,100}", payload[key])
                       for key in ("quote_id", "intent_id"))):
            raise PaperHold("INVALID_PAPER_TERMS", 400)
        if phase == "confirm" and (not isinstance(payload["confirmation"], str)
                                   or not re.fullmatch(r"[A-Za-z0-9_-]{43}", payload["confirmation"])):
            raise PaperHold("INVALID_CONFIRMATION", 400)

        exact = json.dumps([payload[k] for k in ("contract", "side", "size", "price", "quote_id")])
        book = json.dumps([payload[k] for k in ("contract", "side", "quote_id")])
        intent = payload["intent_id"]
        with self._lock, self._db:
            now = self._clock()
            # Idempotency binds both the operator action and the exact quote terms.
            previous = self._db.execute(
                "SELECT receipt FROM fills WHERE intent=? OR exact=? OR book=?", (intent, exact, book)).fetchone()
            if previous:
                raise PaperHold("DUPLICATE_PAPER_FILL")
            self._db.execute("DELETE FROM challenges WHERE expires <= ?", (now,))
            quotes = self._quote_reader(payload["contract"], payload["side"])
            if not isinstance(quotes, (list, tuple)) or len(quotes) != 1 or not isinstance(quotes[0], SimulatedQuote):
                raise PaperHold("MISSING_OR_AMBIGUOUS_QUOTE")
            quote = quotes[0]
            if (quote.contract, quote.side, quote.quote_id, quote.price) != (
                    payload["contract"], payload["side"], payload["quote_id"], payload["price"]):
                raise PaperHold("QUOTE_CHANGED")
            if (not all(type(t) in (int, float) and math.isfinite(t) for t in (now, quote.observed_at, quote.expires_at))
                    or not 0 <= now - quote.observed_at <= 10 or not now < quote.expires_at):
                raise PaperHold("QUOTE_STALE_OR_CLOCK_INVALID")
            if type(quote.available) is not int or quote.available < payload["size"]:
                raise PaperHold("QUOTED_DEPTH_INSUFFICIENT")
            if phase == "prepare":
                duplicate = self._db.execute(
                    "SELECT 1 FROM challenges WHERE intent=? OR exact=?", (intent, exact)).fetchone()
                if duplicate:
                    raise PaperHold("DUPLICATE_PAPER_PREVIEW")
                token = secrets.token_urlsafe(32)
                expires = min(now + 15, quote.expires_at, quote.observed_at + 10)
                if not now < expires:
                    raise PaperHold("QUOTE_STALE_OR_CLOCK_INVALID")
                self._db.execute("INSERT INTO challenges VALUES (?, ?, ?, ?)", (token, intent, exact, expires))
                return {"mode": "isolated_paper", "reason": "EXACT_PAPER_TERMS_AWAIT_CONFIRMATION",
                        "confirmation": token, "expires_at": expires,
                        "terms": {k: payload[k] for k in fields}}
            challenge = self._db.execute(
                "SELECT token FROM challenges WHERE token=? AND intent=? AND exact=? AND expires>?",
                (payload["confirmation"], intent, exact, now)).fetchone()
            if challenge is None:
                raise PaperHold("CONFIRMATION_EXPIRED_OR_TERMS_CHANGED")
            receipt = secrets.token_hex(16)
            cost = str(Decimal(quote.price) * payload["size"])
            self._db.execute("INSERT INTO fills VALUES (?, ?, ?, ?, ?, ?)", (receipt, intent, exact, book, now, cost))
            self._db.execute("DELETE FROM challenges WHERE token=?", (challenge[0],))
            return {"mode": "isolated_paper", "reason": "MANUALLY_CONFIRMED_SIMULATED_FILL",
                    "receipt": receipt, "filled_at": now, "gross_cost": cost,
                    "terms": {k: payload[k] for k in fields if k != "confirmation"}}
