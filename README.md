# bulk-volume-bot

BULK volume farming bot source, dashboard, configuration templates, and sanitized runtime data backups.

## Contents

- `bot/` — Python/aiohttp trading engine, BULK exchange integration, live wallet/order logic, news guard, and API server.
- `static/index.html` — mobile-friendly dashboard single-page app.
- `test/` — engine, live trading, and wallet unit tests.
- `runtime-data/` — point-in-time production snapshots exported from the Docker volume on 2026-12-22:
  - `config.json` — current bot settings.
  - `paper-state.json` — paper/live engine state, logs, pair history, fills, quotes, statistics, and risk state.
  - `wallet.json` — public wallet/sub-account selection metadata only.
- `Dockerfile`, `docker-compose.yml`, `requirements.txt` — production container setup.
- `deploy/` — copy of the VPS auto-pull deployment watcher and systemd units.
- `CODEX.md` — safety and deployment instructions for ChatGPT Codex or another coding assistant.
- `.env.example` — environment variable names only; real secrets are intentionally not committed.

## Security notes

Never commit `.env`, `agent.key`, private keys, seed phrases, Telegram tokens, admin passwords, or API secrets. The production `agent.key` file was deliberately excluded from this repository. `runtime-data/wallet.json` contains public wallet identifiers only, not signing keys.

## Production layout

The live deployment currently runs on the VPS at `/opt/bulk-volume-bot` as Docker container `bulk-volume-bot`, with persistent state in Docker volume `bulk-volume-bot_volumedata` mounted at `/data`. In production `.env` is symlinked to the shared copy-trader environment file; do not overwrite it during deploys.

Automatic deployment is installed on the VPS. Every 2 minutes a systemd watcher checks the public `main` branch, copies new code into `/opt/bulk-volume-bot` without touching `.env` or runtime secrets, rebuilds the `bot` container, and rolls back if the health check fails. Therefore Codex/ChatGPT only needs GitHub access: commit or merge changes to `main`, wait a few minutes, then inspect the dashboard. Direct SSH access from ChatGPT is not required.

Manual emergency deployment from a copy of this repository:

```bash
rsync -av --delete \
  --exclude=.git --exclude=.env --exclude=data --exclude=runtime-data \
  --exclude='__pycache__' --exclude='*.pyc' \
  ./ root@VPS_IP:/opt/bulk-volume-bot/
ssh root@VPS_IP 'cd /opt/bulk-volume-bot && docker compose up -d --build bot'
```

The VPS has limited CPU, so rebuild/restart one bot container at a time. See `CODEX.md` before using ChatGPT Codex on this live trading repository.

## Local development

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
```

The code expects `DATA_DIR` for writable state and `PORT` for the dashboard/API. Live trading requires a separately generated trade-only BULK agent key and explicit wallet approval; keep those secrets outside git.
