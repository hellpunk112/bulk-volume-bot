#!/bin/bash
set -u
export GIT_TERMINAL_PROMPT=0

REPO_URL="${BVB_REPO_URL:-https://github.com/hellpunk112/bulk-volume-bot.git}"
BRANCH="${BVB_BRANCH:-main}"
CACHE="/opt/bulk-volume-bot-upstream"
APP="/opt/bulk-volume-bot"
STATE="/var/lib/bulk-volume-bot-autodeploy"
LOG="/var/log/bulk-volume-bot-autodeploy.log"
LOCK="/run/bulk-volume-bot-autodeploy.lock"

mkdir -p "$STATE"
exec 9>"$LOCK"
flock -n 9 || exit 0

log() {
  printf '%s %s\n' "$(date -Is)" "$*" >>"$LOG"
}

rollback() {
  local backup="$1"
  log "rolling back from $backup"
  docker logs --tail 100 bulk-volume-bot >>"$LOG" 2>&1 || true
  rsync -a --delete \
    --exclude '.env' \
    --exclude 'data/' \
    --exclude 'runtime-data/' \
    "$backup/" "$APP/" >>"$LOG" 2>&1 || true
  cd "$APP" || return
  docker compose up -d --build bot >>"$LOG" 2>&1 || true
  log "rollback completed"
}

log "checking $REPO_URL branch $BRANCH"

if [ ! -d "$CACHE/.git" ]; then
  rm -rf "$CACHE"
  if ! timeout 30 git clone --depth 50 --branch "$BRANCH" "$REPO_URL" "$CACHE" >>"$LOG" 2>&1; then
    log "repository is not fetchable yet; it may still be private or network may be unavailable"
    exit 0
  fi
fi

cd "$CACHE" || exit 1
git remote set-url origin "$REPO_URL"
if ! timeout 30 git fetch --depth 50 origin "$BRANCH" >>"$LOG" 2>&1; then
  log "git fetch failed; repository may still be private or network may be unavailable"
  exit 0
fi

REMOTE_SHA="$(git rev-parse "origin/$BRANCH" 2>/dev/null || true)"
[ -n "$REMOTE_SHA" ] || { log "could not resolve origin/$BRANCH"; exit 0; }

DEPLOYED_SHA="$(cat "$STATE/deployed-sha" 2>/dev/null || true)"
FAILED_SHA="$(cat "$STATE/failed-sha" 2>/dev/null || true)"

if [ "$REMOTE_SHA" = "$DEPLOYED_SHA" ]; then
  exit 0
fi

if [ "$REMOTE_SHA" = "$FAILED_SHA" ]; then
  exit 0
fi

# Documentation, tests, deployment metadata, and sanitized snapshots do not affect
# the running bot. Record those commits without restarting the trading process.
if [ -n "$DEPLOYED_SHA" ] && git merge-base --is-ancestor "$DEPLOYED_SHA" "$REMOTE_SHA" 2>/dev/null; then
  runtime_changed=0
  while IFS= read -r changed_file; do
    [ -n "$changed_file" ] || continue
    case "$changed_file" in
      *.md|.gitignore|.devin/*|deploy/*|test/*|runtime-data/*|pytest.ini|requirements-dev.txt) ;;
      *) runtime_changed=1 ;;
    esac
  done <<EOF_CHANGED_FILES
$(git diff --name-only "$DEPLOYED_SHA" "$REMOTE_SHA" 2>/dev/null || true)
EOF_CHANGED_FILES
  if [ "$runtime_changed" = "0" ]; then
    echo "$REMOTE_SHA" >"$STATE/deployed-sha"
    rm -f "$STATE/failed-sha"
    log "recorded non-runtime commit $REMOTE_SHA without restarting the bot"
    exit 0
  fi
fi

log "deploying $REMOTE_SHA"
if ! git checkout -q -f "$REMOTE_SHA" >>"$LOG" 2>&1; then
  log "checkout failed for $REMOTE_SHA"
  exit 0
fi
git clean -fdx >>"$LOG" 2>&1 || true

BACKUP="$STATE/backup-$(date +%Y%m%d%H%M%S)"
mkdir -p "$BACKUP"
if ! cp -a "$APP/." "$BACKUP/" 2>>"$LOG"; then
  log "backup failed; deployment aborted"
  exit 0
fi

if ! rsync -a --delete \
  --exclude '.git/' \
  --exclude '.env' \
  --exclude 'data/' \
  --exclude 'runtime-data/' \
  --exclude '*.key' \
  "$CACHE/" "$APP/" >>"$LOG" 2>&1; then
  echo "$REMOTE_SHA" >"$STATE/failed-sha"
  log "rsync failed for $REMOTE_SHA"
  rollback "$BACKUP"
  exit 0
fi

cd "$APP" || {
  echo "$REMOTE_SHA" >"$STATE/failed-sha"
  log "application directory missing after rsync"
  rollback "$BACKUP"
  exit 0
}

if ! docker compose build bot >>"$LOG" 2>&1; then
  echo "$REMOTE_SHA" >"$STATE/failed-sha"
  log "docker build failed for $REMOTE_SHA"
  rollback "$BACKUP"
  exit 0
fi

if ! docker compose up -d bot >>"$LOG" 2>&1; then
  echo "$REMOTE_SHA" >"$STATE/failed-sha"
  log "docker start failed for $REMOTE_SHA"
  rollback "$BACKUP"
  exit 0
fi

sleep 15
healthy=0
for attempt in 1 2 3 4; do
  running="$(docker inspect -f '{{.State.Running}}' bulk-volume-bot 2>/dev/null || true)"
  if [ "$running" = "true" ] && docker exec bulk-volume-bot python -c "import socket; s=socket.create_connection(('127.0.0.1', 8091), 3); s.close()" >>"$LOG" 2>&1; then
    healthy=1
    break
  fi
  sleep 5
done

if [ "$healthy" = "1" ]; then
  echo "$REMOTE_SHA" >"$STATE/deployed-sha"
  rm -f "$STATE/failed-sha"
  log "deployed $REMOTE_SHA successfully"
else
  echo "$REMOTE_SHA" >"$STATE/failed-sha"
  log "health check failed for $REMOTE_SHA"
  rollback "$BACKUP"
fi
