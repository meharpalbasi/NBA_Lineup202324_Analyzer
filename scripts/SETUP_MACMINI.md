# Mac mini setup — supplementary data publisher

The Mac mini is the **publisher** of everything in `data/`: it runs
`scripts/run_supplementary.sh` weekly on a home/residential IP and pushes the rich
CSVs to GitHub (on/off, clutch, play types, tracking, hustle, defense tracking,
estimated metrics) **and** the legacy 5-man lineup CSV the
dashboard reads (`NBALineup…BaseAdvanced.csv`, via `--legacy-lineups-only`).

Why a residential machine and not the cloud: `stats.nba.com` (Akamai) blocks
datacenter/cloud IPs (AWS/GCP/Railway/GitHub Actions); a home IP reaches it fine.
nba_api is routed through `curl_cffi` Chrome-TLS impersonation
(`pipeline/nba_http_patch.py`) to pass Akamai's fingerprinting. (This is why the
Railway cron that used to publish the 5-man file was retired in 2026-09 — it had
been missing most of its runs.)

> **Note (resolved 2026-06-03):** the mini was briefly thought to be "blocked" from
> `stats.nba.com`. That was a **false negative in the test command**, not a real block —
> see [`docs/MINI_NBA_BLOCK_DEBUG.md`](../docs/MINI_NBA_BLOCK_DEBUG.md). Use the health
> check below, never a bare header-less request.

| Job | Where | Produces |
|-----|-------|----------|
| `scripts/run_supplementary.sh` (Mon 08:00) | **Mac mini** | on/off, clutch, play types, tracking, hustle, defense, estimated, **legacy 5-man lineup CSV** |
| `scripts/run_rapm.sh` (Sat 08:00) | **Mac mini** | RAPM, chemistry, WPA, refreshed `player_index` |
| `scripts/run_lineups_full.sh` (1st of the month, 14:00) | **Mac mini** | slim 2-man / 3-man lineup files (full lineup fetch, ~2,000 calls, ~2h) |
| `scripts/run_lineups.sh` (Wed + Fri 08:00, **optional**) | Mac mini | legacy 5-man lineup CSV only — load if weekly is too stale in-season |

---

## One-time setup

```bash
# 1. Clone to the path the mini's launchd plist expects (skip if already cloned).
#    ~/apps, NOT ~/Documents: macOS TCC blocks launchd (and orphaned ssh jobs)
#    from ~/Documents, ~/Desktop and ~/Downloads with "Operation not permitted".
mkdir -p ~/apps && cd ~/apps
git clone git@github.com:meharpalbasi/NBA_Lineup202324_Analyzer.git
cd NBA_Lineup202324_Analyzer

# 2. Create the virtualenv the script expects (./venv) and install runtime deps
python3 -m venv venv
./venv/bin/pip install --upgrade pip
./venv/bin/pip install -r requirements-pipeline.txt   # nba_api, pandas, curl_cffi

# 3. Let git PUSH non-interactively from the mini:
#    - SSH (the clone URL above uses SSH): ensure the mini's key is on GitHub (test: ssh -T git@github.com), OR
#    - HTTPS + keychain: git config --global credential.helper osxkeychain, then one manual push.
git config user.name  "Meharpal Basi"
git config user.email "meharpalbasi45@gmail.com"
```

## Health check — use THIS, not a bare curl one-liner

```bash
./venv/bin/python -m pipeline.main --supplementary-only --dry-run
# Expect: "✓ Health check passed — got NNNN rows."
```

> ⚠️ Do **not** test reachability with `curl_cffi … r.get('…/stats/scoreboardv2?…', impersonate='chrome')`.
> The `/stats/*` endpoints **hang ~20s with no response when the NBA headers are missing**,
> even on a perfectly healthy machine — so that one-liner is a false negative. The dry-run
> above exercises the real path (nba_api + the curl_cffi patch + the required headers).
> Background: [`docs/MINI_NBA_BLOCK_DEBUG.md`](../docs/MINI_NBA_BLOCK_DEBUG.md).

## Smoke-test the full publish

```bash
bash scripts/run_supplementary.sh   # pulls main, ~220 calls, commits + pushes CSVs if changed
```

## Install the weekly schedule (launchd)

Use the **`.mini`** plist — the non-`.mini` one has the laptop's paths — installed under
the label filename:

```bash
cp scripts/com.nbalineup.supplementary.mini.plist ~/Library/LaunchAgents/com.nbalineup.supplementary.plist
launchctl load -w ~/Library/LaunchAgents/com.nbalineup.supplementary.plist
launchctl start com.nbalineup.supplementary     # run once now to confirm launchd can drive it
launchctl list | grep nbalineup
tail -f scripts/logs/launchd.out.log scripts/logs/launchd.err.log
```

> If this mini's username / clone path isn't `/Users/meharpal/apps/NBA_Lineup202324_Analyzer`,
> edit the three hard-coded paths in `scripts/com.nbalineup.supplementary.mini.plist` before copying it.

Default schedule: **Mondays 08:00 local**. If the mini is asleep/off then, launchd runs the
job on next wake. To change the time, edit `StartCalendarInterval` in the `.mini` plist, then
reload:

```bash
launchctl unload ~/Library/LaunchAgents/com.nbalineup.supplementary.plist
cp scripts/com.nbalineup.supplementary.mini.plist ~/Library/LaunchAgents/com.nbalineup.supplementary.plist
launchctl load -w ~/Library/LaunchAgents/com.nbalineup.supplementary.plist
```

## Optional: mid-week 5-man lineup refresh (launchd) — Wednesdays + Fridays 08:00

The Monday job already refreshes the legacy 5-man CSV. If you want the every-2-days
cadence the old Railway cron had during the season, also load the lineups-only job
(`scripts/run_lineups.sh`, ~120 calls, a few minutes, commits only when the file changed):

```bash
cp scripts/com.nbalineup.lineups.mini.plist ~/Library/LaunchAgents/com.nbalineup.lineups.plist
launchctl load -w ~/Library/LaunchAgents/com.nbalineup.lineups.plist
launchctl start com.nbalineup.lineups           # optional: run once now
tail -f scripts/logs/launchd.lineups.out.log scripts/logs/launchd.lineups.err.log
```

## Knowing when it has stopped

Nothing on the mini reports a missed run, and launchd does not replay runs missed while the
machine was off (FileVault leaves it at the login screen after a power cut; that cost five weeks
of data in Nov-Dec 2026). `.github/workflows/data-freshness.yml` runs
`scripts/check_freshness.py` daily and fails, with an email from GitHub, once published games
are more than 8 days behind the schedule: a missed Monday run shows up on Tuesday, a missed
Saturday run on Sunday. When it fails, log in to the mini and read `scripts/logs/`.

## Install the monthly full lineup fetch (launchd) — 1st of the month, 14:00

The slim 2-man / 3-man lineup files (`lineups_slim_{3,2}man_<season>.csv`) come from the full
lineup fetch, which is too heavy for the weekly jobs (~2,000 calls, ~2 hours). Without this job
the current season has none, and the site hides its 3-man / 2-man views.
`scripts/run_lineups_full.sh` waits for any weekly job still running, skips the offseason, and
never publishes a file that shrank.

```bash
cp scripts/com.nbalineup.lineups-full.mini.plist ~/Library/LaunchAgents/com.nbalineup.lineups-full.plist
launchctl load -w ~/Library/LaunchAgents/com.nbalineup.lineups-full.plist
tail -f scripts/logs/launchd.lineups-full.out.log scripts/logs/launchd.lineups-full.err.log
```

## Install the weekly RAPM job (launchd) — Saturdays 08:00

The heavy job: RAPM + lineup chemistry + WPA + biggest plays, then a refreshed
player index (`scripts/run_rapm.sh`). Same install dance with the RAPM plist:

```bash
cp scripts/com.nbalineup.rapm.mini.plist ~/Library/LaunchAgents/com.nbalineup.rapm.plist
launchctl load -w ~/Library/LaunchAgents/com.nbalineup.rapm.plist
launchctl start com.nbalineup.rapm              # optional: run once now (takes ~1h+)
tail -f scripts/logs/launchd.rapm.out.log scripts/logs/launchd.rapm.err.log
```

Notes:
- **First run per season is a backfill** (~2.5h: it fetches + caches every game's
  play-by-play under `data/rapm_cache/`); weekly runs after that only fetch new
  games (~1h early season, minutes late season).
- The **3-yr pooled RAPM** only computes once the two *prior* seasons are also
  cached on this machine (`multi_cache_ready` guard — it logs and skips
  otherwise). To backfill them once, overnight:
  `NBA_SEASON=2024-25 venv/bin/python -m pipeline.fetch_rapm && NBA_SEASON=2023-24 venv/bin/python -m pipeline.fetch_rapm`
- Saturday is deliberate: it can't race the Monday supplementary job.

## Retire the laptop's job (do this once, on the laptop)

So the laptop and mini don't both push and race:

```bash
# ON THE LAPTOP (not the mini):
launchctl unload ~/Library/LaunchAgents/com.nbalineup.supplementary.plist
```

The laptop can still publish on demand with `bash scripts/run_supplementary.sh`; only its
*scheduled* agent is retired.

## Useful commands

```bash
launchctl list | grep nbalineup                                            # is it loaded?
launchctl start com.nbalineup.supplementary                                # run now
launchctl unload ~/Library/LaunchAgents/com.nbalineup.supplementary.plist  # disable
grep -E "Legacy|WARN" scripts/logs/launchd.out.log | tail -5               # did the 5-man lineup step work?
```

## See also
- [`docs/MINI_NBA_BLOCK_DEBUG.md`](../docs/MINI_NBA_BLOCK_DEBUG.md) — why the "block" was a false negative.
- [`docs/DATA_SOURCES.md`](../docs/DATA_SOURCES.md) — the whole data-publishing picture.

## Publishing & remote-ops notes (2026-07-05)

- **Git pushes use a dedicated deploy key**, not the keychain: remote is
  `git@github-nba:…` (ssh alias in `~/.ssh/config` → `~/.ssh/id_ed25519_nba`,
  registered as a write deploy key on this repo). The macOS keychain is LOCKED
  in ssh/headless sessions, so the old https remote hung every scripted
  `git push` with error `-25308`.
- **Launching long jobs over ssh: use `screen -dmS <name> …`**, never
  `nohup … & disown`. macOS tears down the TCC grant when the ssh session
  exits, and the orphaned process dies with "Operation not permitted" on its
  first ~/Documents access. Detached screen sessions survive with permissions
  intact (that's how the 2026-07 lineup/shot-hex backfills ran).
- **The repo lives in `~/apps/`, not `~/Documents/`** (moved 2026-09-05). launchd has
  no TCC grant for ~/Documents at all: the weekly agent had *never* run successfully
  there (`launchctl print` showed `runs = 1`, exit 78, "Operation not permitted").
  ~/apps is outside TCC's protected folders, so launchd and screen jobs both work.
- **The `github-nba` ssh alias is what every push depends on.** A later project's
  setup overwrote `~/.ssh/config` on 2026-07-05 and silently removed it for two
  months. If pushes fail with "Could not resolve hostname github-nba", re-add:
  `Host github-nba / HostName github.com / User git / IdentityFile ~/.ssh/id_ed25519_nba / IdentitiesOnly yes`.
- If a job's push is rejected (main moved while it ran):
  `git pull --rebase origin main && git push origin main` — data commits
  rebase cleanly.

## Season rollover (October) — nothing to do

Since 2026-09 the rollover is automatic end to end:

- **Season string:** `pipeline/season.py` flips to the new season on **1 October**
  (`NBA_SEASON` still overrides). The legacy 5-man file follows the same rule, so
  `NBALineup<new season>_…csv` appears on the first Monday run after games are played.
- **Empty weeks before opening night:** fetchers skip empty results, `run_rapm.sh`
  exits cleanly until `player_stats_<season>.csv` exists, so nothing is published
  until real games are in.
- **RAPM agent stays loaded all year** (offseason runs refit from cache in seconds
  and commit nothing). The prior seasons' PBP cache (`data/rapm_cache/`) and
  shot-detail cache are on the mini, so the 3-yr pooled fit never refetches.
- **IPM prior:** `run_rapm.sh` self-applies the frozen SPM weights to a new
  season, refreshes the schedule, recomputes team power ratings and pregame win
  probabilities on every weekly run.
- **Frontend:** the season list is generated and the current season is verified
  hourly against the published files — no entry to add.

The one remaining manual step is post-season, not at tip-off:

1. **After the season ENDS**: add it to `_season_list()` in
   `pipeline/compute_winprob.py` so the win-probability model retrains on it,
   then refresh the published Brier/calibration tables on the frontend
   methodology page. Between bumps only the logistic coefficients age (drift
   ~0.006 mean |ΔP| per year); the ratings themselves are recomputed live.
