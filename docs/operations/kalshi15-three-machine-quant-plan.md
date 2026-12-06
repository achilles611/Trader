# Kalshi BTC 15m | Three-machine paper research plan

Decision: 2026-12-06. Scope: Lane II market research and paper replay only. Nothing here starts a job, changes permissions or enables execution. No funded-account interaction, real orders, credentials, raw capture, or machine addresses in Git.

## Ownership and current evidence

| Machine | Owns | Acceptance evidence |
| --- | --- | --- |
| Hecate | Single capture: books, public trades, BTC reference, contract metadata, official outcomes | A complete 24-hour capture and a reconnect test. Report missing intervals, capture coverage, lag, freshness, and two-sided book availability. |
| Ares | Frozen-tape replay and scoring | Identical ledgers across worker counts. Start at four CPU workers, then compare 1/2/4/8 for throughput and responsiveness. |
| Atlas | Dataset versions, model fit and calibration, comparison rules, and paper-only review | Reproducible manifests and an untouched forward holdout before model promotion. |

Atlas, Hecate, and Ares reproduced the same historical smoke test: three simulated fills, two wins, one loss, −$0.28 after modeled costs and final reconciliation. It was one input, not three independent trials. It did not run P2/P5, train Evo, or establish edge. The prior Hecate capture stopped before its intended end; complete the feed-quality gate before real model training.

## Sequence

1. Benchmark market odds: YES midpoint as the probability baseline, no-trade as the ledger control, and the existing minute-five midpoint-favorite rule as a paper execution control.
2. Benchmark settlement distance: for a threshold contract, z = (reference − strike) / expected remaining price move; estimate remaining scale from recent volatility and time left. Map z to probability. Match the actual ticker's settlement convention, including any average and boundary rule. Only include settlement-window observations already known at each decision; a BTC spot proxy is a feature, not an outcome.
3. Fit a regularized logistic correction: logit(p) = logit(clipped YES midpoint) + intercept + beta·features. Start with z, trailing 10 s and 30 s BTC returns, spread and snapshot size imbalance (bid size − ask size)/(bid size + ask size). Keep one decision per ticker at minute five. Run an ablation without book features. Use order-flow imbalance only after capturing usable ordered updates.
4. Compare shallow boosted trees and the existing 5→8→1 Evo prototype only on the same eligibility, cost and split rules. Evolve feature subsets and bounded settings inside the training/validation folds only. Select on forward probability quality and robustness after costs, not the best historical ledger. Add decision times and mixed horizons as a separate phase, scoring each independently before combining.
5. Keep public Polymarket wallet cohorts separate: lagged wallet signals with measured copy delay, eligibility and actual costs. Do not infer identities from Kalshi public market data. Lane III NQ depth remains independent.

## Capture and validation gates

- Log exchange and receipt timestamps separately, sequence information when available, instrument rules, feed/source identity, and reconnect markers. Replay decision inputs must have been available as of the decision; never forward-fill across gaps. Snapshot-only collection makes no exchange freshness or OFI claims. Maintain one writer and separate immutable tapes/manifests with hashes.
- First run: 24-hour Hecate capture-quality test with one planned reconnect and clean recovery. Then replay the benchmarks on Ares and freeze the manifest, eligibility, fee and cost configuration before Atlas fits the logistic challenger.
- 96 clean unique settlements is a pipeline gate only. Target 28 calendar days of capture for the first serious comparison and preserve the final week untouched. Walk forward by day; group all rows for a contract and embargo labels not yet available at fitting. Fit calibration inside training folds only; report paired Brier/log loss, reliability, eligible coverage, net paper P&L, drawdown and per-day stability against controls.
- Model paper EV per contract: YES = p − executable ask − fee − additional slippage; NO = (1−p) − executable ask − fee − additional slippage. Use the first valid executable quote after modeled latency and check displayed size; reject stale, crossed, missing or gap-contaminated books. Avoid double counting the spread or slippage. Use applicable venue/market/date fees, not the smoke test's flat fee. Stress with worse latency and another 1–2 cents per contract. Do not promote a model on one lucky block or a result that disappears when stressed.
- Record tape SHA-256, code revision, configuration and fee snapshot, train/validation/test dates, and outcome provenance with every run. No repeated peeking at the holdout. Passing paper validation does not unlock live execution.

References: [Kalshi order-book updates](https://docs.kalshi.com/websockets/orderbook-updates), [crypto settlement overview](https://help.kalshi.com/en/articles/13823838-crypto-markets), [fee schedule](https://kalshi.com/fee-schedule), [order-flow imbalance research](https://arxiv.org/abs/1011.6402).
