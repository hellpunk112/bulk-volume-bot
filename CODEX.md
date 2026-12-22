# ChatGPT Codex operating guide

This repository controls a **live real-money trading bot**. Make small, reviewable changes only.

## Deployment model

- Direct VPS/SSH access is not needed and should not be requested from Codex.
- A systemd watcher on the VPS checks the public `main` branch every 2 minutes.
- When a new commit appears, it copies the code into `/opt/bulk-volume-bot`, excluding `.env`, runtime data, and `*.key` files, then rebuilds and restarts only the `bot` Docker container.
- If the new container fails its health check, the watcher attempts to restore the previous source tree and rebuild it.
- After pushing to `main`, wait about 2-5 minutes before judging production behavior.

## Safety rules

- Never commit `.env`, `agent.key`, private keys, seed phrases, API keys, Telegram tokens, admin passwords, or VPS credentials.
- Do not disable beta-stability, structural-break, liquidity, positive-only exit, emergency-loss, or exposure protections unless the user explicitly approves the exact risk change.
- Do not increase position size, leverage, pair count, or loss limits as a shortcut to create volume.
- Prefer small pull requests or small commits with a clear explanation of expected trading behavior.
- Preserve the ability to run the dashboard and tests locally.

## Validation before pushing

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
```

The repository currently has some pre-existing test failures around strict spread-entry behavior. Do not claim the suite is clean unless all tests pass; compare failures before and after your change and run at least the targeted tests for edited logic.

## Useful production facts

- Production container: `bulk-volume-bot`
- Production source path: `/opt/bulk-volume-bot`
- Persistent state: Docker volume `bulk-volume-bot_volumedata` mounted as `/data`
- Dashboard/API internal port: `8091`
- Public dashboard: `https://volume.hellpunk.duckdns.org`
- Production `.env` is intentionally outside git and must not be overwritten.
