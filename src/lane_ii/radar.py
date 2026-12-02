"""Offline view of hash-bound Lane II research outputs. No collector or account imports."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import sqlite3


REGISTRY = (
    "runtime/lane-ii-continuous-rd/engineering/research/WALLET_REGISTRY.json",
    "2badc531e077185e0c84c264aef8adfd202cde79b79cb1082cd78f97498411af",
)
COHORT_DB = (
    "docs/operations/kalshi-lane-ii-integration/btc-comparison-recovery-20261102/results/"
    "cohort-settlement-20261103T0422Z/read-copy/experiment.sqlite",
    "b4e229e1e8f31606502f77de98d8a88170ea0771efafa797a0f48dceea352964",
)
KALSHI = {
    "20261003T1943Z-confidence-paper": "c1a326f2a759c82302f5cf6d355eae14edb6d1978ac4aed853fca80bad20fd5f",
    "20261003T224511Z-force1-paper": "a1168993f81c03ec6f5939ed4c835015c840f1a8de8b5cbadfcb4d2542ca1c14",
    "20261004T145545Z-available-four-cycles": "79e392520cb3bac194ecdf9010a7cda49d753b5ec95ac81320c3d44acf7bcff1",
}
REPLAY_HOLD = "Saved evidence only. No current, executable quote is connected."
REGISTRY_SCHEMA = "LANE_II_WALLET_QUALITY_REGISTRY_V1"


def bound_bytes(path, expected, limit):
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("Evidence digest or size failed verification.")
    return raw


def source_record(key, label, expected, detail=None):
    return {"id": key, "label": label, "status": "unavailable" if detail else "verified",
            "sha256": None if detail else expected, "expected_sha256": expected,
            "detail": detail or "Saved Lane II evidence matched its recorded SHA-256."}


def wallet_rows(document):
    if (document.get("schema") != REGISTRY_SCHEMA or document.get("source_scope") != "btc15"
            or document.get("source_sha256") != "c0bd4f1decd0bb2c5f7fbf94130778abab629bf42dc1ad0b04a9286b73fe99fa"):
        raise ValueError("Wallet registry lineage is unavailable.")
    rows = document["members"]
    if (Counter(row["cohort"] for row in rows) != {"PRIMARY": 8, "PROBATION": 2}
            or len({row["wallet"].lower() for row in rows}) != len(rows)):
        raise ValueError("Wallet registry membership is ambiguous.")
    result = []
    for row in rows:
        if not re.fullmatch(r"0x[0-9a-f]{40}", row["wallet"]):
            raise ValueError("Invalid wallet identity.")
        result.append({"id": row["wallet"], "name": row["name"], "group": row["cohort"],
                       "admission": row["historical_admission"], "eligible": False,
                       "reasons": [row["eligibility_reason"], "CURRENT_DESTINATION_QUOTE_MISSING"],
                       "source": "wallet-registry"})
    return result


def utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat().replace("+00:00", "Z")


def cohort_activity(connection, members):
    # Same independent price2_5s baseline as the Lane II paper console. Limit the
    # timeline to the newest source, fill and skip per wallet, preserving event time.
    connection.row_factory = sqlite3.Row
    known = {row["id"] for row in members}
    entries = []
    for row in connection.execute("""
        SELECT * FROM (
            SELECT wallet, side, slug, leader_price, first_seen,
                   row_number() OVER (PARTITION BY wallet ORDER BY first_seen DESC, intent DESC) AS idx
            FROM signals
        ) WHERE idx = 1 ORDER BY wallet
    """):
        if row["wallet"] in known:
            entries.append({"at": utc(row["first_seen"]), "venue": "Polymarket",
                            "subject_id": row["wallet"], "kind": "Source observation",
                            "detail": f"{row['side']} {row['slug']} at source price ${row['leader_price']}.",
                            "source": "cohort-paper"})
    for row in connection.execute("""
        SELECT * FROM (
            SELECT d.wallet, d.at, d.status, d.reason, s.slug,
                   row_number() OVER (
                       PARTITION BY d.wallet, d.status ORDER BY d.at DESC, d.intent DESC
                   ) AS idx
            FROM decisions AS d JOIN signals AS s ON s.intent = d.intent AND s.wallet = d.wallet
            WHERE d.sleeve = 'price2_5s'
        ) WHERE idx = 1 ORDER BY wallet, status
    """):
        if row["wallet"] in known:
            entries.append({"at": utc(row["at"]), "venue": "Polymarket", "subject_id": row["wallet"],
                            "kind": "Paper fill" if row["status"] == "FILLED" else "Paper rejection",
                            "detail": f"{row['slug']} · {row['reason']} · price2_5s",
                            "source": "cohort-paper"})
    return entries


def kalshi_market(document, source):
    evaluation = document["last_evaluation"]
    contract = evaluation["ticker"]
    if (not re.fullmatch(r"KXBTC15M-[A-Z0-9]+-[A-Z0-9]+", contract)
            or contract != document["ticker"] or evaluation.get("synthetic") is not False
            or document["paper"]["policy"]["mode"] != "LOCAL_PAPER" or document["counts"]["order_calls"] != 0):
        raise ValueError("Contract or paper provenance failed verification.")
    trade = document["paper"].get("last_trade")
    if trade and trade.get("ticker") != contract:
        trade = None
    # Only associate a price with its exact contract, side and timestamp.
    # The last recorded fill and the terminal evaluation are distinct events.
    side = trade["side"] if trade else "YES"
    quote = (trade["entry_price"] if trade else (evaluation.get("quote") or {}).get("yes_ask"))
    at = (trade["quote_at"] if trade else (evaluation.get("book_fetch") or {}).get("received_at"))
    try:
        if side not in {"YES", "NO"} or not at or not Decimal("0") < Decimal(str(quote)) < Decimal("1"):
            quote = None
    except (ValueError, InvalidOperation):
        quote = None
    reason = evaluation["reason"]
    indicators = [{"scope": "terminal", "name": "Recorded signal", "value": evaluation["signal"], "detail": reason},
                  {"scope": "terminal", "name": "Observation samples", "value": str(evaluation["observation_samples"]),
                   "detail": evaluation["phase"]}]
    policy = document.get("period_policy") or {}
    if policy.get("mode"):
        indicators.append({"scope": "run", "name": "Period policy", "value": policy["mode"],
                           "detail": document.get("rules_version") or policy["mode"]})
    direction = (trade or {}).get("direction") or {}
    if direction.get("basis"):
        indicators.append({"scope": "entry", "name": "Decision basis", "value": direction["basis"],
                           "detail": f"{direction.get('samples', 0)} recorded midpoint samples"})
    for name, reading in (direction.get("confluence") or {}).get("features", {}).items():
        indicators.append({"scope": "entry", "name": name.replace("_", " ").upper(),
                           "value": reading.get("side") or reading["state"],
                           "detail": reading.get("reason") or reading.get("method") or reading["state"]})
    state = "stale" if quote is not None else "missing"
    reasons = [reason, "SAVED_QUOTE_STALE" if quote is not None else "QUOTE_MISSING"]
    if evaluation.get("raw_reason") and evaluation["raw_reason"] != reason:
        reasons.append(evaluation["raw_reason"])
    # Contract labels use the archived close, independently of the time of a fill.
    title = "BTC 15m"
    if evaluation.get("close_time"):
        close = datetime.fromisoformat(evaluation["close_time"].replace("Z", "+00:00"))
        if close.utcoffset() is None:
            raise ValueError("Contract close has no time zone.")
        title += close.astimezone(timezone.utc).strftime(" · %d %b %Y, %H:%M UTC close")
    market = {"id": contract, "title": title, "side": side,
              "quote": str(quote) if quote is not None else None, "quote_at": at if quote is not None else None,
              "quote_state": state, "quote_kind": "Paper entry price" if trade else "Observed YES ask",
              "eligible": False, "reasons": reasons, "indicators": indicators, "source": source}
    def event(at, kind, detail):
        return {"at": at, "venue": "Kalshi", "subject_id": contract, "kind": kind,
                "detail": detail, "source": source}
    events = [event(evaluation["evaluated_at"], "Saved evaluation",
                    f"{evaluation['signal']} · {reason}")]
    if trade:
        events.append(event(trade["entered_at"], "Paper entry",
                            f"{trade['quantity']} {trade['side']} at ${trade['entry_price']}"))
        if trade.get("closed_at"):
            events.append(event(trade["closed_at"], "Paper exit", trade.get("exit_reason") or trade["state"]))
    return market, events

def artifact_state(path):
    try:
        stat = path.stat()
        return stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns
    except OSError:
        return None


@lru_cache(maxsize=2)
def saved_cohort_activity(path, digest, file_state, wallet_ids):
    # Hash the bounded closed analysis copy before opening it as immutable.
    # Check file identity again after the query. No operational ledger is used.
    if file_state is None:
        raise FileNotFoundError
    bound_bytes(path, digest, 48 * 1024 * 1024)
    db = sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        db.execute("PRAGMA query_only=ON")
        events = cohort_activity(db, [{"id": wallet} for wallet in wallet_ids])
    finally:
        db.close()
    if artifact_state(path) != file_state:
        raise ValueError("Saved cohort evidence changed while reading.")
    return events


def radar_snapshot(evidence_root):
    """Read only known local artifacts. A missing venue never hides the other one."""
    root = Path(evidence_root).resolve()
    sources, wallets, markets, events = [], [], [], []
    def report(key, label, sha, exc=None):
        detail = None
        if isinstance(exc, FileNotFoundError):
            detail = "Saved evidence file unavailable at the configured evidence root."
        elif exc is not None:
            detail = "Saved evidence could not be verified."
        sources.append(source_record(key, label, sha, detail))

    rel, sha = REGISTRY
    try:
        wallets = wallet_rows(json.loads(bound_bytes(root / rel, sha, 64 * 1024)))
        report("wallet-registry", "Polymarket · frozen wallet registry", sha)
    except (OSError, ValueError, KeyError, TypeError) as error:
        report("wallet-registry", "Polymarket · frozen wallet registry", sha, error)

    rel, sha = COHORT_DB
    try:
        if not wallets:
            raise ValueError("Frozen identity unavailable")
        path = root / rel
        events.extend(saved_cohort_activity(path, sha, artifact_state(path), tuple(w["id"] for w in wallets)))
        report("cohort-paper", "Polymarket · baseline paper decisions", sha)
        sources[-1]["detail"] = (
            "Verified closed analysis copy. Shows the most recent source observation, paper fill and rejection "
            "per wallet in the price2_5s baseline, where recorded."
        )
    except (sqlite3.Error, OSError, ValueError, KeyError, TypeError) as error:
        report("cohort-paper", "Polymarket · baseline paper decisions", sha, error)

    for run, sha in KALSHI.items():
        label = "Kalshi · " + run
        try:
            path = root / "runtime/lane-ii-kalshi-btc15m-poc" / run / "run-receipt.json"
            doc = json.loads(bound_bytes(path, sha, 1024 * 1024))
            market, activity = kalshi_market(doc, run)
            markets.append(market)
            events.extend(activity)
            report(run, label, sha)
            sources[-1]["detail"] = (
                "Verified saved evaluation and latest retained paper trade for this contract. "
                f"The run reported {doc['paper']['entries']} paper entries across all observed periods."
            )
        except (OSError, ValueError, KeyError, TypeError) as error:
            report(run, label, sha, error)
    events.sort(key=lambda e: datetime.fromisoformat(e["at"].replace("Z", "+00:00")), reverse=True)
    markets.sort(key=lambda m: m["id"], reverse=True)
    return {"schema": "BEEZ_RADAR_V1", "mode": "replay", "sources": sources, "wallets": wallets,
            "markets": markets, "activity": events, "controls": {"enabled": False, "reason": REPLAY_HOLD}}
