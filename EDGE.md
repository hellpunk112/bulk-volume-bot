# BULK Edge — independent $1,000 research bot

**Release status: runnable paper service + read-only live preflight. A staged live order lifecycle is included for offline tests, but actual live submission is not wired into the service or enabled.** The preceding research engine has ten inherited live-strategy test failures and has not been validated against the venue's current API or a historical full-depth replay. A good preflight does not unlock live trading. Do not point the Devin bot at this branch, merge this branch into main, or run the existing V2 deploy script.

## Isolation

| Resource | BULK Edge |
|---|---|
| Git branch | standalone/bulk-edge |
| Checkout (suggested) | /opt/bulk-edge |
| Compose project | bulk-edge |
| Container | bulk-edge-research |
| Host binding | 127.0.0.1:8093 |
| Docker volume | bulk-edge-paper-state |
| Container data path | /bulk-edge-data |
| Admin token | EDGE_TOKEN, generated separately |
| Exchange account | None for paper; separate public subaccount for read-only preflight |

No production directory, V1/V2 data volume, configuration, keys, environment, proxy changes, or deployment watcher is used. No wallet key is requested or generated. The Edge image intentionally installs no signing dependency. The data directory requires a private mode, marker and exclusive process lock. Corrupt or foreign state is refused rather than reset. Never reuse a live account belonging to another bot, even on the same VPS. A dedicated subaccount and separate trade-only authorization will be mandatory for any future live execution release. Shared VPS CPU and API rate limits are still shared resources; monitor them.

## Paper rules
- Capital $1,000; gross capacity $800; maximum $200 per symbol and two disjoint pairs; no additional leverage. These are the previous research envelope, not a change to the Devin bot.
- Daily loss trigger 1%, drawdown trigger 5%, one-way mode, positive conservative after-cost entry gate. The risk thresholds are not guaranteed maximum losses; delayed execution or market gaps can exceed them.
- Short-horizon cost-first signed evidence, dynamic beta hedge, queue-aware maker simulation, proportional taker hedge, and modeled taker exits. No synthetic volume from quotes or canceled orders. The model reports simulated volume, not actual exchange volume.
- Risk, feed and news checks before entry. Configure an accessible ForexFactory-compatible news feed from the existing VPS, or the bot rejects entries. Paper-only exit recovery can continue with fresh books after pauses. Unverified timestamp/aggressor semantics may cause zero modeled maker fills, and downtime funding is not fully reconstructed.
- Dashboard reports maker share, quote attempts, cancellations, hedge failures, mark-to-market cost per $100k and paper equity.

## Run only after explicit permission to install on VPS

The following is a deployment recipe for the owner to review, not an installation that has been performed. Do not run this in /opt/bulk-volume-bot or its watcher.

```sh
git clone --branch standalone/bulk-edge --single-branch https://github.com/hellpunk112/bulk-volume-bot.git /opt/bulk-edge
cd /opt/bulk-edge
umask 077
test ! -f .edge.env && printf 'EDGE_TOKEN=%s\n' "$(openssl rand -hex 32)" > .edge.env
# Verify 8093 is unused before starting; do not kill any existing process.
ss -ltn | grep ':8093' || true
# Optional: set EDGE_NEWS_URL to an approved accessible XML feed in .edge.env.
docker compose --env-file .edge.env -f compose.edge.yaml up -d --build
curl -fsS http://127.0.0.1:8093/healthz
```

Add public (not secret) `EDGE_OWNER`, `EDGE_LIVE_ACCOUNT` and `EDGE_DEVIN_ACCOUNT` entries to .edge.env only for read-only live preflight; account address configuration is not needed for paper. Restart only Edge after config changes. Keep the file private and never commit it. Use the dashboard token privately. From a trusted client, tunnel localhost using SSH port forwarding, or configure a separate authenticated HTTPS reverse proxy only after reviewing the change. Do not reuse the Devin site's path or change its Caddy configuration. No remote browser is required for the paper service.

Docker is not installed in the development workspace, so the Docker image build and VPS installation remain unverified. Local Python service smoke test and automated HTTP checks passed. Run the local service outside Docker with an empty directory named bulk-edge-data, a private token, and a reachable news feed:

```sh
python -m venv .venv
. .venv/bin/activate
pip install 'aiohttp>=3.10,<4'
export EDGE_TOKEN="$(openssl rand -hex 32)"
python -m bot.edge --data-dir "$HOME/bulk-edge-data" --mode both
```

Separate shutdown (preserve ledger):
```sh
docker compose --env-file .edge.env -f compose.edge.yaml down
```

Do not use down -v. Do not remove the existing Devin bot's container or data volume.

## Tests and live release gate
36 focused tests passed (Edge, paper and staged live lifecycles, cost-first, audit and V2). Full suite: 122 pass, 10 inherited V1 failures; no new failures. Local service served health and authenticated $1,000 dashboard, refused live startup, and created no wallet or agent key. No real order, exchange account mutation, VPS deployment, or live settings changes. No current public feed end-to-end test, Docker build, or measured profitability yet.

Before release of actual live order submission: verify venue fee schedule, candle/trade schemas and private order/fill reconciliation; fix the inherited live execution failures; validate the staged Edge live state machine (durable pre-submit intent, post-only acknowledgement/cancellation, partial hedge, reduce-only exit and unknown-order halt), wire its execution scheduler and private fill reconciliation, implement portfolio-level multi-pair live operation and real account risk checks; run matched paper trials; inspect tail losses and realized costs; approve separately. Never simply flip liveTradingEnabled on the research engine.
