#!/usr/bin/env python3
"""Fail when the published data has fallen behind the NBA schedule.

Run daily by .github/workflows/data-freshness.yml. Standard library only, and
it reads nothing but two CSVs, so it runs anywhere:

    python3 scripts/check_freshness.py
    python3 scripts/check_freshness.py --today 2026-12-18   # replay a date

Rules, both driven by the schedule so the offseason, the All-Star break and
the weeks before opening night never raise a false alarm:

  1. Game logs (daily supplementary job). Every regular-season or playoff
     game played more than GAME_LOG_MAX_LAG_DAYS ago must be covered by
     team_game_logs_<season>.csv. One missed run is forgiven; two in a row
     fail here on the second day.
  2. Schedule (Saturday RAPM job, which refetches it). Games dated more than
     SCHEDULE_MAX_LAG_DAYS ago must not still be marked unplayed. A missed
     Saturday run fails here on Sunday. A few stragglers are tolerated, because a postponed
     game can keep its old date for a while.
  3. From 1 November to 1 April both files must exist for the current season.

The playoff schedule only reaches the repo through the Saturday job, so a
total outage that starts mid-playoffs is caught by the games already on the
schedule at that point, not by later rounds.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import sys
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

GAME_LOG_MAX_LAG_DAYS = 2   # daily job: yesterday's games are in by 08:00
SCHEDULE_MAX_LAG_DAYS = 8   # weekly job
# team_game_logs carries exactly these two season types.
LOGGED_STAGES = {"Regular Season", "Playoffs"}
SCHEDULED_STAGES = {"Regular Season", "Play-In", "Playoffs"}
UNPLAYED = 1  # schedule STATUS: 1 = scheduled, 3 = final
MAX_STALE_UNPLAYED = 5


def current_season(today: dt.date) -> str:
    """Same 1 October rollover as pipeline/season.py."""
    start = today.year if today.month >= 10 else today.year - 1
    return f"{start}-{(start + 1) % 100:02d}"


def read_rows(path: Path) -> list[dict]:
    with path.open(newline="") as fh:
        return list(csv.DictReader(fh))


def game_date(row: dict) -> dt.date | None:
    try:
        return dt.date.fromisoformat(str(row.get("GAME_DATE", ""))[:10])
    except ValueError:
        return None


def check(today: dt.date) -> list[str]:
    season = current_season(today)
    start_year = int(season[:4])
    sched_path = DATA_DIR / f"schedule_{season}.csv"
    logs_path = DATA_DIR / f"team_game_logs_{season}.csv"
    log_cutoff = today - dt.timedelta(days=GAME_LOG_MAX_LAG_DAYS)
    sched_cutoff = today - dt.timedelta(days=SCHEDULE_MAX_LAG_DAYS)
    print(f"Season {season}, today {today}. Game logs must cover {log_cutoff}; "
          f"the schedule must be final through {sched_cutoff}.")

    missing = [p.name for p in (sched_path, logs_path) if not p.exists()]
    if missing:
        in_season = dt.date(start_year, 11, 1) <= today <= dt.date(start_year + 1, 4, 1)
        if in_season:
            return [f"{', '.join(missing)} not published, and the season is under way."]
        print(f"{', '.join(missing)} not published yet; nothing to check before 1 November.")
        return []

    schedule = [(game_date(r), r) for r in read_rows(sched_path)]
    schedule = [(d, r) for d, r in schedule if d]
    logged = [d for d in (game_date(r) for r in read_rows(logs_path)) if d]
    latest_logged = max(logged) if logged else None
    print(f"Game logs run through {latest_logged or 'nothing'}.")

    problems = []

    # 1. Games played long enough ago that are newer than anything in the logs.
    overdue = sorted(
        d for d, r in schedule
        if r.get("STAGE") in LOGGED_STAGES and d <= log_cutoff and (latest_logged is None or d > latest_logged)
    )
    if overdue:
        problems.append(
            f"Game logs stop at {latest_logged or 'nothing'}, but {len(overdue)} scheduled games from "
            f"{overdue[0]} to {overdue[-1]} are {GAME_LOG_MAX_LAG_DAYS} or more days old. "
            "The daily supplementary job (scripts/run_supplementary.sh) has not published."
        )

    # 2. Old games the schedule still calls unplayed: the schedule is not being refetched.
    def unplayed(row: dict) -> bool:
        try:
            return int(float(row.get("STATUS", ""))) == UNPLAYED
        except ValueError:
            return False

    stale = sorted(d for d, r in schedule if r.get("STAGE") in SCHEDULED_STAGES and d <= sched_cutoff and unplayed(r))
    print(f"Schedule lists {len(stale)} games on or before {sched_cutoff} as unplayed.")
    if len(stale) >= MAX_STALE_UNPLAYED:
        problems.append(
            f"The schedule still marks {len(stale)} games from {stale[0]} to {stale[-1]} as unplayed. "
            "The Saturday RAPM job (scripts/run_rapm.sh) has not published."
        )

    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--today", type=dt.date.fromisoformat, default=dt.datetime.now(dt.timezone.utc).date())
    args = parser.parse_args()

    problems = check(args.today)
    if not problems:
        print("OK: published data is current.")
        return 0
    for p in problems:
        print(f"::error title=Stale data::{p}")
    print("Check the Mac mini: is it logged in, and what do scripts/logs/ say? See scripts/SETUP_MACMINI.md.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
