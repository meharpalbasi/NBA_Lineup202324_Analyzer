#!/bin/bash
# run_lineups_full.sh
# -----------------------------------------------------------------------------
# Monthly refresh of the slim 2-man / 3-man lineup files the site's /lineups
# size switch and the profile pairings card read
# (`lineups_slim_3man_<season>.csv`, `lineups_slim_2man_<season>.csv`).
#
# They are built from the FULL lineup fetch (5/3/2-man × every measure type,
# ~2,000 API calls, ~2 hours), which is too heavy for the daily and weekly jobs. Without
# this job the current season has no slim files at all: 2026-27 had none until
# December. Monthly is a compromise between freshness and load on
# stats.nba.com; the files keep only lineups with 100+ minutes, so they move
# slowly.
#
# launchd: scripts/com.nbalineup.lineups-full.mini.plist (1st of the month,
# 14:00, well clear of the 08:00 and 09:00 jobs). Residential IP only.
# -----------------------------------------------------------------------------
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_DIR"

PYTHON="${REPO_DIR}/venv/bin/python"
LOG_DIR="${REPO_DIR}/scripts/logs"
mkdir -p "$LOG_DIR"

ts() { date '+%Y-%m-%d %H:%M:%S'; }
echo "===== $(ts) — full lineup fetch (slim 2/3-man) starting ====="

if [ ! -x "$PYTHON" ]; then
  echo "ERROR: venv not found at $PYTHON. Run the one-time setup (see scripts/SETUP_MACMINI.md)." >&2
  exit 1
fi

# 0. Every job pulls and pushes main, so never overlap one that is running
#    late. Give up after 3 hours rather than queue forever.
waited=0
while pgrep -f 'scripts/run_(supplementary|rapm)\.sh' >/dev/null; do
  if [ "$waited" -ge 180 ]; then
    echo "[$(ts)] Another job has been running for 3h — giving up until next month." >&2
    exit 1
  fi
  echo "[$(ts)] Another pipeline job is running — waiting…"
  sleep 60
  waited=$((waited + 1))
done

# 1. Sync with remote first.
echo "[$(ts)] Syncing with origin/main…"
git pull --rebase --autostash origin main

SEASON="${NBA_SEASON:-$("$PYTHON" -c 'from pipeline import config; print(config.SEASON)')}"
LOGS="data/team_game_logs_${SEASON}.csv"

# 1a. New-season guard: the slim export derives each lineup's team from the
#     on/off file, and there is nothing to fetch before opening night.
if [ ! -f "data/on_off_${SEASON}.csv" ] || [ ! -f "$LOGS" ]; then
  echo "[$(ts)] No data for ${SEASON} yet — nothing to do."
  exit 0
fi

# 1b. Offseason guard: skip when no game has been played in the last 35 days.
#     35 (not 30) so the run on the 1st after the Finals still captures the
#     complete season.
DAYS_SINCE_GAME="$("$PYTHON" - "$LOGS" <<'PY'
import csv, datetime, sys
with open(sys.argv[1], newline="") as fh:
    dates = [r["GAME_DATE"][:10] for r in csv.DictReader(fh) if r.get("GAME_DATE")]
print((datetime.date.today() - datetime.date.fromisoformat(max(dates))).days if dates else 9999)
PY
)"
if [ "$DAYS_SINCE_GAME" -gt 35 ]; then
  echo "[$(ts)] Last ${SEASON} game was ${DAYS_SINCE_GAME} days ago — offseason, nothing to do."
  exit 0
fi

# 2. The heavy fetch. It writes the raw lineups_{5,3,2}man files (gitignored)
#    and then the slim exports. Carry on if it exits non-zero: the guard below
#    decides whether what it produced is publishable.
echo "[$(ts)] Fetching ${SEASON} lineups (5/3/2-man, about 2 hours)…"
NBA_SEASON="$SEASON" "$PYTHON" -m pipeline.main --lineups-only --season "$SEASON" \
  || echo "[$(ts)] WARN: lineup fetch exited non-zero."

# 3. Never publish a slim file that got smaller: lineups only accumulate
#    minutes within a season, so fewer rows means a partial fetch.
for size in 3 2; do
  f="data/lineups_slim_${size}man_${SEASON}.csv"
  [ -f "$f" ] || continue
  old=$( (git show "HEAD:$f" 2>/dev/null || true) | wc -l | tr -d ' ')
  new=$(wc -l < "$f" | tr -d ' ')
  if [ "$new" -lt "$old" ]; then
    echo "[$(ts)] WARN: $f shrank ($old → $new rows) — keeping the published file."
    git checkout -- "$f"
  fi
done

# 4. Two hours have passed, so sync again, then publish only the slim files.
git pull --rebase --autostash origin main
git add "data/lineups_slim_3man_${SEASON}.csv" "data/lineups_slim_2man_${SEASON}.csv" 2>/dev/null || true
if git diff --staged --quiet; then
  echo "[$(ts)] No changes — slim lineups already current."
else
  git commit -m "data: refresh slim 2/3-man lineups - $(date '+%Y-%m-%d')"
  # Another job may have pushed while this one ran; rebase onto it and retry once.
  git push origin main || { git pull --rebase --autostash origin main && git push origin main; }
  echo "[$(ts)] Pushed updated slim lineups."
fi

echo "===== $(ts) — done ====="
