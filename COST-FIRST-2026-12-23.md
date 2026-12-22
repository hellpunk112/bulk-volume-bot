# Cost-first V2 research experiment

## Objective
Maximize genuine executed round-trip volume per capital-hour **subject to nonnegative conservative modeled net PnL**, not a mandatory trade quota. Report realized and mark-to-market cost per $100,000 of simulated executed notional, maker share, quote attempts, cancellations, hedge completions and failed-hedge rescues. Positive net is preferred; no assumed rebates or future incentives. A negative cost means net profit. Results must include open exposure and fees.

Historical snapshot (from prior audit, NOT this variant): ~$175,831 live volume and -$37.36 net, equivalent to ~$21.25 cost per $100,000. The 35 recorded spread trades lost $13.21, with average win ~$0.98 and loss ~$2.19. This is a reference, not a matched comparison.

## Changes
- Explicit paper research variant: V2_RESEARCH=cost-first. Baseline V2, original audit research and production execution stay default unchanged.
- Signed conditional 5/15/30/60 minute candidate horizons from aligned closed 5-minute bars: past-only beta estimates, distinct training and validation segments, current signal confirmation, beta agreement and a mean-reversion residual half-life filter. The half-life heuristic is not a formal cointegration test. If fast data is unavailable, fall back to the original hourly evidence. If fast data exists but evidence fails, reject; do not force trades.
- Remove the research-only 25% cost markup/absolute $0.02 minimum. Still reject negative conservative modeled net after execution cost, adverse funding and extra hedge allowance. Existing liquidity, news, one-way, exposure, beta stability and structural-break checks retained. No changed live limits.
- Rank passing opportunities by potential two-leg round-trip turnover per gross-capital holding time, then cost and modeled net; no orders to meet quota.
- Simulate passive entry on one leg only if modeled savings exceed a hedge allowance, then hedge the actually filled amount at depth VWAP with slippage. Queue ahead equals displayed quantity; only timestamped opposite-aggressor prints at the exact quote consume it. No touch fills or duplicates, no quote volume, no assumed rebates. Cancel after 30s or first partial fill; immediately attempt hedge; otherwise model an orphan unwinding on executable fresh books. Exit models two taker fills. No live orders or wallet.
- Adaptive smaller net-positive profit target, optional shorter net-nonnegative expiry, existing 1h hard time cap and baseline loss exit.
- API exposes cost/100k and maker/hedge metrics.

## Running locally (isolated, no live)
Use a NEW directory, different from all live and existing paper directories:
```sh
DATA_DIR="$(mktemp -d)" V2_RESEARCH=cost-first V2_TOKEN='<local-test-token>' HOST=127.0.0.1 PORT=8093 python -m bot.v2
```
Do not share state directories or deploy/merge this branch. The research mode will reject baseline state and another research variant's state.

## Validation & limits
Unit tests exercise synthetic queue and partial fills, duplicate/wrong-side/stale prints, failed hedge rescue, realized accounting, fast holdout rejection, half-life and cost gate. They do not establish real market returns. No historical aligned full-depth order book/trade replay or live public feed verification was available in this workspace. 5m candle timestamp semantics and print side semantics must be verified against the public feed before interpreting paper results. The maker model may miss real fills; does not model matching-engine latency, cancellations ahead, or queue priority changes. It may also overestimate fillability; taker hedge and exits are depth snapshots rather than atomic fills. Fee schedule is configured, not independently verified. Passive exits and formal cointegration validation remain future research. Shorter horizons and breakeven modeled edge do not guarantee realized breakeven. One-hour fallback is not a short-horizon signal. Keep a matched out-of-sample paper A/B experiment against baseline, and include open positions before comparing cost, turnover, loss tails, and hedge failures. Require no deterioration in risk or exposure before asking for explicit approval for any live changes.
