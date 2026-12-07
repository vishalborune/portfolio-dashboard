# Portfolio Dashboard — Project Memory

Real-time Indian smallcap stock portfolio dashboard for a household of 3 users.
Built iteratively over several sessions in Claude.ai chat; migrating to Claude Code
for continuity. This file is the "memory" that chat couldn't reliably carry forward.

## Who this is for
- **Vishal** (non-technical, Chennai, Windows) — builds/maintains this, portfolio_id 1
- **Lakshmi** — primary active investor, portfolio_id 2 (~₹3.3 Cr), trades via Kite,
  uses a weekly 10/20/40-week EMA flowchart methodology ("TheWrap" TA rules) for
  entries/exits, staged entries at 10-DMA (tranche 1) / 21-DMA (tranche 2 & final)
- **Abinaya** — Lakshmi's partner, portfolio_id 3 (~₹1.5 Cr), trades via Upstox

## Stack
- **DB**: Supabase (Postgres). **KNOWN GOTCHA: silent 1,000-row query cap.**
  Always query `ORDER BY ... DESC` for time-series data so the cap trims
  history, never recent data. Never assume an ascending query is complete.
- **Hosting**: Render — TWO Streamlit Web Services from the same repo (distinguished
  by `APP_TENANT` env var "vishal" / "lakshmi") PLUS one **Background Worker**
  (`worker.py`, added 23-Jul-2026) that is now the PRIMARY runtime for live alerts
  + filings. Web services on free tier (watch memory/perf); the worker is Starter
  (~$7/mo) because free workers sleep.
- **CI/CD**: GitHub Actions, single workflow `.github/workflows/alerts.yml`
- **App**: Streamlit (`app.py`), Python throughout
- **Alerting**: Telegram (bot + group chat), email via Resend
- **AI summaries**: Claude reads filing PDFs natively via the API's document block
  — no OCR/text-extraction pipeline. **RESULTS filings: Opus 5 (`RESULTS_MODEL`,
  29-Oct-2026); every other filing: Haiku 4.5 (`SUMMARY_MODEL`).**

## Files (repo root unless noted)
| File | Purpose |
|---|---|
| `app.py` | Streamlit dashboard — holdings, watchlist, journal, fundamentals |
| `db.py` | All Supabase reads/writes |
| `notify.py` | Telegram + email (Resend) delivery. `send_telegram` RETURNS False on failure (doesn't raise) — callers must check it. Honors `ALERTS_DRY_RUN`. |
| `xirr.py` | XIRR (money-weighted return) for the dashboard/digest |
| `backtest.py` | Offline flowchart backtest helper (not in any scheduled job) |
| `app_lakshmi.py` | Tiny entry shim for the lakshmi tenant |
| `signals.py` | Weekly EMA flowchart states, entry-zone (DMA) math |
| `alerts.py` | The alert engine — states, volume spikes, watchlist entries, filings, digest |
| `bhavcopy.py` | Official NSE/BSE daily price files — the Yahoo-blind-spot fix |
| `delivery.py` | NSE + BSE daily delivery % pipeline |
| `fundamentals.py` | Screener.in scraper — Market Cap/PE/Book Value (Yahoo `.info` is blocked) |
| `exit_audit.py` | 30/60/90-day post-exit price checks |
| `corporate_actions.py` | Split/bonus adjustment for bhavcopy prices + unadjusted-gap detector (see House Rule 10) |
| `dryrun.py` | Test-run any alert mode against live data, PRINTING what would be sent — no Telegram, no DB writes (`python dryrun.py deals\|eod-entries\|filings-nse\|states\|fast-poll\|digest`) |
| `screener_data.py` | Deterministic screener.in parser — quarterly table, annual P&L, ROCE/ROE, promoter/pledge trend. **Python computes every QoQ/YoY %.** `python screener_data.py HFCL` |
| `thesis.py` | Stage-2 thesis scorecard (7 pillars /14 + verdict). Opus 5 + web search researches only DU/SM/GV; RQ/MG/VA come from screener_data, TE is scored in Python. `python thesis.py "<name>" [--reason ..] [--send]` |
| `fy_tracker.py` | FY return-target tracker (50% for each book, Lakshmi 04-Oct-2026): Modified Dietz FY-to-date return vs a compounding pace line. ONE module feeds the dashboard card (`app.render_fy_target`) and the digest block, so they can't disagree. `python fy_tracker.py` prints all four books. Also the **monthly returns heatmap** (`monthly_returns`, `python fy_tracker.py monthly [store]`). |
| `worker.py` | **The always-on alert engine (Render Background Worker).** Live checks every 60s in market hours (weekdays) + NSE filings every 3 min + BSE filings every 2h **7 DAYS** (companies file board-meeting outcomes/results on Saturdays; the RSS feed is a ~1-day snapshot so a weekend filing ages off before Monday — `_within(..., weekends=True)` for filings, weekday-only for live/market checks; 01-Aug-2026, Vishal caught it). Exists because GitHub Actions' scheduler DROPPED entire mornings (23-Jul-2026: no scheduled run between 23:22 and 11:20). Shares `alerts.compute_fast_levels` / `alerts.fast_cycle` with the GitHub job so the two can never diverge. Start command must be `python -u worker.py` — without `-u` Python buffers stdout and the Render logs look dead. |
| `scanner.py` | **Stock-picking setups → "New Stock Setups" Telegram group** (Vishal + Lakshmi, 01-Nov-2026). Every NSE stock from 5 years of NSE's own daily files, split/bonus-adjusted from `data/corp_actions.json`. `python scanner.py scan` prints; `run [weekly\|daily] [--force]` is the GitHub job. See the section below. |
| `.github/workflows/alerts.yml` | The single CI workflow — see Schedule below |
| ~~`*_schema.sql`~~ | (Historical — schema was applied to Supabase directly; no `.sql` files are committed in the repo.) |

## THE CORE HOUSE RULES (learned the hard way — do not violate)
1. **Yahoo Finance is unreliable for: SME/Emerge stocks, most indices, and
   `.info`/fundamentals calls from datacenter IPs (Render/GitHub Actions).**
   It has gone from "sometimes fails" to "100% blocked" more than once.
   Default posture: **own the data** — fetch from NSE/BSE's own official
   daily files (bhavcopy) instead of relying on Yahoo for anything price-
   or-fundamentals related on smallcap/SME names. Yahoo is fine for
   ordinary NSE mainboard live quotes.
2. **A wrong number is worse than a blank one.** Every parser should have
   an identity/sanity check (e.g. fundamentals.py's page-title match)
   rather than silently accepting a plausible-looking wrong value.
3. **Every fetch failure logs WHY** (HTTP status, byte count, a content
   snippet) — never just "failed" or empty-and-silent. This is the
   difference between diagnosing in 2 minutes vs. burning hours.
4. **Never couple a new/fragile fetch into the longest-running job.**
   (Lesson from bolting an index-fetch into the 2-year backfill: turned a
   1hr job into 5.5hrs for zero rows.) New fragile things get their OWN
   fast diagnostic mode first (see `python bhavcopy.py check`), proven
   before going anywhere near a backfill.
5. **Verify a symbol/URL against the REAL file before trusting a web
   search's claim about what exchange something trades on.** Multiple
   times this session, search said "NSE-listed" and the real bhavcopy file
   proved it BSE-only (or vice versa). Ground truth = the actual exchange
   file, not an article.
6. **Cast numpy/pandas types to plain Python (`float()`, `int()`) at every
   DB write boundary.** `int64`/`float64` silently fail Supabase's JSON
   serialization — caught this bug live in the digest snapshot code.
7. **A "non-empty" API response isn't automatically a USABLE one.** Add
   minimum-length/stub guards (e.g. the digest benchmark rejects a Yahoo
   index series under 60 days) before letting a source "win" a fallback
   chain.
8. **Pandas `.sum()` silently treats NaN as 0** in aggregations — always
   handle missing prices explicitly (e.g. value at cost, not at NaN×qty=0).
9. **`@st.cache_data` on functions that depend on session state (like
   active portfolio) must include ALL discriminating params in the cache
   key** — caching just `_active_pf()` caused cross-portfolio bugs.
10. **bhavcopy stores RAW, split/bonus-UNADJUSTED prices.** A corporate
   action steps the price overnight (CWD's 4:1 bonus, ex-date 02-Jan-2026:
   ₹1970→₹415), leaving old high prices beside new low ones — which inflated
   the 40W EMA to ₹567 and fired a FALSE 🔴 EXIT while the stock never broke
   its real 40W EMA (~₹302). Fix (21-Jul-2026): `corporate_actions.py` holds a
   registry of events and adjusts pre-ex-date prices ON READ at the single
   chokepoint `db.get_sme_daily_prices` (raw DB rows stay untouched —
   authoritative + reversible). A >25% overnight-gap detector runs in the
   daily bhavcopy job and via `python corporate_actions.py`; any gap with no
   registry entry is flagged loudly (fail-visible). **To add an event: verify
   the ratio against the BSE/NSE filing (rule #5), append one dict to
   `CORPORATE_ACTIONS`.** `price_divisor` = shares multiplier (4:1 bonus or
   1:5 split → 5).
   **Second event caught 06-Aug-2026 — Time Technoplast (532856.BO) 1:1 bonus,
   ex/record 23-Sep-2025 (₹477.75→₹227.35), divisor 2.** It had been UNADJUSTED
   since the ticker was added (22-Jul-2026), inflating the 40wEMA to ₹211.1 and
   firing a **FALSE 🔴 EXIT** (close ₹207.3 just under it); adjusted, the 40wEMA
   is ₹189.95 and the real state is **MAINTAIN/ADD** (close above all EMAs). Same
   failure mode as CWD — verified vs multiple sources AND our own raw price step.
   Lesson: when a NEW bhavcopy ticker is added, its full backfill can contain an
   OLD unadjusted split/bonus — the detector will flag it on the next daily run,
   so act on that flag (don't let it recur silently every run).
   **Third event caught 25-Sep-2026 — E2E Networks (E2E.NS) 9:1 bonus, ex-date
   05-Jun-2026 (₹4,313.60→₹452.90), divisor 10.** Vishal asked why the flowchart said
   EXIT while price sat above its 50-DMA. The 40wEMA read ₹1,468 against a ₹652 close;
   adjusted it is ₹426 and the true state is **MAINTAIN/ADD**. It had been a FALSE
   EXIT in every digest since the 01-Sep backfill (held by Vishal AND Lakshmi). Ratio
   verified two ways: NSE's own file steps ÷10, and Kite credited 450 bonus shares on
   50 held. **Why it lived for weeks despite the detector:** (a) the detector's
   Telegram goes to the Lakshmi group only (Vishal opted out) and nobody acted on it;
   (b) run locally, `corporate_actions.py` crashed on Windows cp1252 while printing
   its ⚠️ findings — the detector died BEFORE naming the ticker (now UTF-8 safe, same
   fix as alerts.py/bhavcopy.py). **A detector finding that nobody owns is the same
   as no detector** — when the nightly health Telegram flags an unadjusted gap, that
   is the day to register it. The 25-Sep digest (both books) still shows E2E as EXIT;
   the next states run self-heals with "E2E → MAINTAIN/ADD (was EXIT)".
   **Fourth event, registered 18-Oct-2026 — Shukra Pharmaceuticals 1:10 split, ex/record
   21-Mar-2025 (BSE ₹236.00 → ₹24.05), divisor 10, for BOTH `524632.BO` (Vishal) and
   `SHUKRAPHAR.BO` (Lakshmi) — same raw series under two tickers.** Unadjusted it lifted
   the 40wEMA to ₹44.25 vs ₹42.40 adjusted; state MAINTAIN/ADD either way, so no false
   signal — but it had sat unregistered since the 02-Sep backfill. Verified vs Business
   Standard / Goodreturns / Trendlyne and our own raw step (House Rule #5).
   **THE DETECTOR ITSELF WAS HALF-BLIND UNTIL 04-Nov-2026.** `scan_supabase` built its ticker
   list with a plain `select("ticker")`, which hit Supabase's silent 1,000-row cap: 67 of 174
   tickers were scanned while it still printed "all clear". It now walks the table one ticker
   at a time and prints how many it scanned; a failed scan returns None and reports "NOT all
   clear" instead of an empty, clean-looking result. The full scan found five real splits,
   registered from NSE's own record (`data/corp_actions.json`) and matched to the raw step:
   **KOTAKBANK** 14-Jan-2026 ÷5 (a FALSE EXIT on Lakshmi's watchlist: 40wEMA ₹605 vs ₹459
   close; true ₹412, MAINTAIN/ADD), **COFORGE** 04-Jun-2025 ÷5, **GLOBAL** 10-Dec-2024 ÷2.5,
   **JTLIND** 14-Nov-2024 ÷2, **BECTORFOOD** 12-Dec-2025 ÷5.
   `EXPLAINED_STEPS` holds checked steps that are NOT share-count changes, so they stop being
   re-flagged nightly: the Strides/OneSource (06-Dec-2024) and Sterlite/STL Networks
   (24-Apr-2025) demergers, which have no true ratio and were left unadjusted (a trial
   adjustment moved the 40wEMA ₹1,036→₹1,030 and ₹580.1→₹579.6, no state change), and real
   NBIS/RKLB moves (no split on record). Rows more than 7 days apart no longer count as an
   overnight step, so a sold stock's stored rows can't false-flag; the cost is that a split
   during such a data gap isn't caught here.
   **Testing gotcha:** `signals` caches per process even in bare scripts, so compare
   before/after readings in separate processes (a same-process trial returned identical
   numbers and proved nothing).
   **SPLITS AND BONUSES ARE NOW AUTOMATIC (04-Nov-2026, Vishal: "we just need the right data
   ... you figure out what is needed").** Nothing here needs a person. The registry above stays
   as hand-verified history and always wins over the automatic record within a week.
   - **Record:** `corporate_actions.sync` (GitHub `ca-sync` job, 07:07 and 20:08 IST, 7 days)
     writes `data/corp_actions_auto.json` from NSE's API (bulk, includes FUTURE ex-dates; no
     longer limited to today), BSE's daily file (`_bse_events`, for `.BO` names) and Yahoo (US,
     and a last-resort check on a fresh unexplained crash). **BSE's corporate-action API answers
     a home IP but 403s GitHub, so don't reintroduce it:** the daily file works anywhere and
     restates `FACE_VALUE` and `TOTAL NO OF SHRS` on the ex-date. It gives no advance notice, so a
     BSE-only event lands the same evening; a dual-listed `.BO` ticker also gets NSE's record,
     matched on BSE's `SC_NAME`, and one event counts from one source only (same-date entries
     multiply). Backtest of `_bse_events` over 412 files, Mar-2025 to Nov-2026, against NSE's
     record: of 128 events visible in BSE's data, 123 right ratio, 1 wrong (RM Drip's 5:7 read as
     1:1), 4 missed (two 1:10 bonuses and two UEL events), 0 false alarms. Before changing that
     rule, re-run this backtest: each tweak moved other names. Only stored tickers reach the
     file, so a commit and the redeploy it causes are rare (8 events in 2.4 years). A failed
     source keeps what's on file and turns the run red, which emails the owner. Tick-box
     `ca_sync_now` runs it alone. This also closes a hole the gap detector can't: a 1:4 bonus
     only steps the price 20%, under its 25% line.
   - **Prices:** `adjust_prices` reads the record. A future ex-date changes nothing until the
     day arrives; on the ex-date morning history is already restated, so the live quote and the
     levels agree before the evening file. An automatic event must also fit the real step
     (`_step_fits`, ×/÷1.6) once rows exist on both sides, or it's skipped and logged, so a wrong
     or cancelled record can't divide good prices.
   - **Our records:** `apply_due` (worker from 08:00 IST before the levels, GitHub as backstop)
     credits holdings on the ex-date: a price-0 lot, quantity up, average down, invested
     unchanged. Without it a 1:5 reads as an 80% loss and fires the 10%-below-cost stop. Watchlist
     target and support levels are divided, marker in the note. Idempotent; a hand-entered
     price-0 lot within -7/+60 days of the ex-date counts as done. Only ex-dates from
     `AUTO_CREDIT_FROM` (05-Nov-2026): the audit found no holding that had missed a credit.
     Consolidations are logged, not applied. US quantities stay fractional; India floors.
   - **FIFO:** a lot noted `Auto split x<f>` rescales older lots in `db.fifo_lots`; a bonus stays
     a separate zero-cost lot. `fy_tracker` needs the price-0 lot either way, because it rebuilds
     opening shares backwards and prices them at RAW closes, so never rewrite old lots instead.
   - **Alerts:** `alerts._gap_hold` holds stop, state and entry alerts for a name with an
     unexplained >25% one-session FALL in the last 5 days (a rise isn't split-shaped). The cost is
     that a genuine 25% crash can alert up to 5 days late; a false EXIT is worse.
   - **Exit audit:** `restate_to_sale_scale` puts later prices on the sale's share scale. Goodluck
     sold ₹1,284 on 13-Aug, 2:1 bonus 21-Aug: the audit told the group "saved 60%" when the stock
     had RISEN 21%. Journal ids 64 and 66 were repaired (×3 on the 30d and 60d prices).

## Dashboard performance: `db._bust()` must NOT clear market caches (01-Sep-2026)
It used to call `st.cache_data.clear()`, which drops EVERY cache in the app — including
`signals.fetch_weekly` (4h), `states_for_holdings` (4h), `fetch_entry_zones` (20m),
`fetch_live_prices`, fundamentals and delivery %. So saving ONE watchlist support level
threw away 3 years of weekly bars for all 73 tickers and the next render refetched the
lot from Yahoo. Vishal: *"everytime a stock is amended it takes so much time to load
again"* — bulk editing was effectively impossible.
Now it clears only `_USER_EDITED_CACHES` (realised, watchlist, notes, transactions,
journal). Market data doesn't change because a target price was typed; fundamentals and
delivery % are refreshed by the nightly jobs and snapshots by the Friday digest, so none
of them belong in a post-write invalidation. **When adding a new cached DB reader that
the USER edits, add its name to that tuple** — and never reintroduce a blanket clear.
Note this also compounded the Yahoo-blocked outage: every edit triggered a fresh
~73-ticker history storm from the 512 MB web service.

## Architecture: portfolio-scoping
Every table has `portfolio_id`. Alerts aggregate per (group, ticker) so a
stock BOTH Lakshmi and Abinaya hold gets ONE Telegram message tagged
`[Both]`, not two. Dedup (state changes, volume spikes, entry zones, filings)
is always keyed to include portfolio/group scope — never just ticker alone,
or one person's alert can suppress another's.
**Telegram routing: only `TELEGRAM_ALERT_GROUPS = {"lakshmi"}` receives pushes**
(alerts.py) — Vishal (portfolio 1, "vishal" group) opted OUT; his data still shows
on his dashboard and he can get the email digest, but no Telegram. So an alert
scoped only to the "vishal" group is computed then dropped at the send gate.
**VISHAL'S OWN INDIA GROUP "Vishal Portfolio Alerts", chat -5218769622 (30-Nov-2026).** One copy
of every alert, never the same message in both groups. `alerts.route_group` is the single rule at
every holding/watchlist→group mapping (states, volume, adds, stops, 10wEMA, watchlist
entries/support/5EMA, filings, deals). For the "vishal" group: (a) his HOLDINGS get position
alerts unless Lakshmi or Abinaya also HOLD the stock (then Lakshmi's group sends the same state/
volume alerts); Lakshmi merely WATCHING it does not suppress them ("When I have it in my portfolio,
let the portfolio alerts keep coming through"); (b) his own WATCHLIST (pf1) gets watchlist alerts
unless Lakshmi's group holds or watches the name ("two watchlists"); (c) FILINGS and DEALS go once:
to Lakshmi's group if it holds or watches the stock, else to his (`news=True`). Known overlap: a
name he holds that Lakshmi watches can fire his "add zone" and Lakshmi's "2nd-tranche entry" on the
same day (different meaning, kept). Co-held names' loss stop uses Lakshmi/Abinaya's cost, not his.
States are still computed and stored for every pf1 row, only the alert is skipped. The group is on
only when `notify.GROUP_CHAT_IDS["vishal"]` (env `TELEGRAM_CHAT_ID_VISHAL`) is set, and
`chat_id_for_group("vishal")` NEVER falls back to the default chat (Lakshmi's group). If Lakshmi's
lists can't be read it routes anyway (a duplicate beats a lost alert). Morning brief/levels,
shareholding alerts and the digest teaser stay Lakshmi-only; Vishal's digest stays email.
**This is exactly why filings must union ALL holders' groups per symbol** — a
stock held by both Vishal and Lakshmi must not be scoped to {vishal} alone (that
was the 23-Jul filings bug: Vishal's holdings row processed first → Lakshmi
silently got nothing). Every alert path aggregates per (group, ticker); run_filings
was the one that regressed and is now fixed.

**ALPHABETIC BSE TICKERS WERE SILENTLY SKIPPED (fixed 02-Sep-2026).**
`tracked_universe` could only resolve a BSE name when its symbol IS the scrip code
(`524632.BO`), because the BSE bhavcopy is matched by code. `XBOM:PARMESHWAR` and
`XBOM:SHUKRAPHAR` therefore got NO stored price and showed **CMP = None** on the
dashboard while their state and DMAs worked — because those come from Yahoo history,
which does carry them. Vishal spotted it on Abinaya's book.
Fixed by registering both in `SME_STOCKS` with codes read from the real BSE file
(House Rule #5): **PARMESHWAR -> 544330**, **SHUKRAPHAR -> 524632** (the same company
Vishal holds as `XBOM:524632` — both identifiers now map to one code). Backfilled
523/523 days; CMP now resolves from bhavcopy for both.
**The silent skip was the real bug** — `tracked_universe` now WARNS loudly, naming any
BSE ticker it cannot match and telling you to add a `scrip_code`. A ticker that
disappears without a message is exactly the failure mode this project keeps paying for.

## Price data: bhavcopy now covers EVERY tracked ticker (01-Sep-2026)
`bhavcopy.tracked_universe(client)` reads holdings + watchlist live and merges over
`SME_STOCKS` (curated entries WIN — their BSE scrip-code / series-ST rules are more
specific). Universe went **16 -> 80** at no extra request cost: we already download
NSE's whole ~3,500-symbol file, we simply keep more rows. First run extracted **80/80**.
WHY: Yahoo has blanked the dashboard repeatedly (states, EMAs and CMP all empty while
DB-sourced columns rendered fine) and has dropped the latest session three times —
false HFCL EXIT, wrong Today's P&L, and the digest reconcile false-block.

**BACKFILL DONE (01-Sep-2026): 523/523 trading days, 39,048 rows, 8.8 min.**
80/81 tickers now have >=`MIN_BHAV_DAILY_ROWS`(60) so bhavcopy WINS as the daily source
the moment the read path flips; 73/81 have >=315 rows (enough for the 45-week state).
The 8 below that are genuine recent listings (Indo-Mim 25 rows, Clean Max 133,
Shadowfax 156, Advent 210) — they have all the history that exists.
`store_prices` is BATCHED (one upsert per day, 0.10s for 80 rows); unbatched this
backfill would have been ~39,000 sequential requests, ~78 min of pure latency.
**Verifying it, I hit House Rule #1 myself:** `.limit(60000)` does NOT beat Supabase's
silent 1,000-row cap, so a check showed "12 rows per ticker" and looked like total
failure. Use `select(..., count='exact')` to count, never len() of a capped select.

**PHASE 2 TURNED OUT TO BE DONE BY THE BACKFILL (02-Sep-2026).** `fetch_weekly` and
`_fetch_daily` were ALREADY bhavcopy-first — they just required
`MIN_BHAV_WEEKS`(20) / `MIN_BHAV_DAILY_ROWS`(60) before our data could win, and before
the backfill nothing met that bar. Now every backfilled ticker carries ~100 weeks /
~500 days, so our own data wins automatically. **Verified by monkeypatching
`yf.download` to return empty (i.e. Render's blocked conditions): HFCL still resolves
105 weekly + 260 daily bars and states MAINTAIN/ADD.** No code switch was needed.
Yahoo now only supplies the intraday LIVE quote, which already falls back to the
bhavcopy EOD close.

**Empty-Yahoo no longer discards our own history.** Both fetchers used to `return
pd.DataFrame()` when Yahoo came back empty — throwing away a short bhavcopy series they
had already loaded. On Render that turned Indo-Mim (listed 30-Jul-2026, 6 weeks) into
"⚠️ NO PRICE DATA — fetch failed" when the honest answer was "BUILDING 6/45w". Both now
fall back to the short series: some real history beats none, and the BUILDING label
states the shortfall honestly.

**PHASE 1 ONLY — the read path is NOT switched yet.** bhavcopy and Yahoo run in
PARALLEL so the new data can be proven before anything depends on it (the project's own
rule: prove a new source with a fast diagnostic first). Switching
`signals._fetch_daily` to prefer bhavcopy for mainboard names is Phase 2, and needs a
~2-year backfill first.

**HEALTH MONITORING — Vishal's condition for depending on this data was "I need to know
if something is wrong asap".** `bhavcopy.report_health(client)` runs at the end of the
daily job and TELEGRAMS any finding:
  1. COVERAGE — any tracked ticker with no stored price at all
  2. STALENESS — any ticker whose newest row is >5 days old
  3. AGREEMENT — stored close vs Yahoo for the same date, >1% is reported with BOTH
     numbers. This also double-nets the corporate-action watchdog, since an unadjusted
     split shows up as a huge divergence (Yahoo adjusts history, bhavcopy stores RAW —
     House Rule #10).
Run read-only anytime: **`python bhavcopy.py health`**. Verified 01-Sep-2026: coverage
and freshness pass, **68 tickers agree with Yahoo**.
**The sample size is always reported, never just the verdict** — the first version used
`history(start=d0, end=d0)`, and Yahoo's `end` is EXCLUSIVE, so it compared ZERO tickers
while printing "Yahoo agreement passes". A check that silently checks nothing is worse
than no check; "0 compared" is now itself a finding.
`bhavcopy.py` also reconfigures stdout to UTF-8 (same cp1252 crash already fixed in
alerts.py — its findings carry emoji and exist to explain failures).

## Exchange HOLIDAY files are REPUBLISHES of the previous session (02-Oct-2026)
On Gandhi Jayanti NSE served `sec_bhavdata_full_02102026.csv` (HTTP 200, 3,534 rows)
whose every row is stamped **DATE1 = 01-Oct-2026** — Thursday's file under Friday's
name — and BSE served `bhavcopy021026_CSV.ZIP` likewise. The nightly job trusted the
FILENAME and stored a phantom 2-Oct bar for all 79 names (closes AND volumes identical
to 1-Oct). The digest was unaffected (same closes; the index file is NOT republished on
holidays, hence its honest "index to 1 Oct — latest available" note), but a phantom
trading day skews the daily DMAs/peaks. Fixed: `fetch_nse_bhavcopy` rejects a file
whose DATE1 ≠ the requested date (logs why), and `extract_prices_for_date` skips BSE on
such a day (BSE's file has no trade-date column; both exchanges share the calendar —
`_nse_file_exists` tells "republish rejected" apart from "NSE download failed"). The 79
phantom rows were deleted (backup `outputs/phantom_rows_2026-10-02.json`). House Rule #7
in action: a 200 with 400 KB of real-looking data was still not that day's data.

**The reverse case, a REAL weekend session (08-Nov-2026, Diwali Muhurat on a Sunday).** NSE and
BSE both published genuine files (DATE1 08-Nov-2026), but the worker's price store was
weekday-only, so the session never reached `sme_daily_prices`. I then wrongly called RKFORGE's
₹723.20 "stale Yahoo" during a digest re-send: it was the Sunday close, and the reconcile
reference (`_bhav_reference`, which then skipped weekends; it tries them since 09-Nov) was the one a session behind. The 88 rows were
backfilled, and the worker now also tries on weekends, hourly; a normal weekend has no file and a
republished one fails the DATE1 check. Still weekday-only: the live poller, the evening
states/stops/entry passes and the GitHub backstop crons, so a rare weekend session gets no alerts
until Monday's runs. **When a stock's price "disagrees" around a special session, check the
exchange file for that date before calling either side stale.**

## Known SME/BSE-only tickers requiring bhavcopy (not Yahoo)
`bhavcopy.py`'s `SME_STOCKS` dict is the single source of truth. Currently
tracks: OBSCP, TCL, UTSSAV, VIESL (NSE Emerge), SSEGL (NSE Emerge, series ST),
CWD-MS, HSIL-MT, TRUECOLORS, LEHAR, SGRL (BSE, matched by scrip_code — NOT
by symbol string), plus HDFCSML250.NS / MOSMALL250.NS (Nifty Smallcap 250
ETFs, used as the portfolio benchmark proxy — see below).
Added 22-Jul-2026 after the Kwality bogus-quote incident: the BSE holdings stored
by NUMERIC scrip code — **539997.BO (Kwality/KPL), 532856.BO (Time Technoplast),
532829.BO (Lehar), 542669.BO (BMW)** — were being priced by YAHOO. All four
verified present in the real BSE bhavcopy before adding (rule #5).
**Transition guard:** `signals.MIN_BHAV_DAILY_ROWS` (60) / `MIN_BHAV_WEEKS` (20)
— a newly-tracked ticker has ~0 bhavcopy rows until the backfill runs, and a few
bars would make junk EMAs/peaks, so bhavcopy only WINS once it has real history;
until then Yahoo's daily bars are used (they're fine — it's the LIVE quote that
lies). **After adding a ticker here, run the bhavcopy backfill** or it stays on
Yahoo. **`python bhavcopy.py backfill [TICKER ...]` (fixed 18-Oct-2026):** `backfill()`
used to call `extract_prices_for_date` with NO universe, which silently fell back to the
16 curated `SME_STOCKS` — so every backfill since the 01-Sep full run (which was done via
a script passing the universe) re-wrote those 16 and gave newly added holdings/watchlist
names NOTHING (6 new watchlist names: 0 rows after a full 9-min run). It now uses
`tracked_universe(client)`; pass tickers to load only new names (still ~9 min — it reads
every day's file). A BSE SME name can be added by scrip code (`XBOM:544773`) and
`tracked_universe` resolves it with no `SME_STOCKS` entry.
**New names are now backfilled automatically (09-Nov-2026): `python bhavcopy.py backfill-new`**, the
first step of the GitHub `ca-sync` job (07:07 + 20:08 IST), which then runs `corporate_actions.py sync
full` (from Jun-2024) so an OLD split in the new history is recorded before the evening states run.
Rolex Rings (watchlist, 09-Nov) had a 1:10 split in Oct-2025 that the default 90-day window would
never see: unrecorded, its 40wEMA would have read ~10x high and fired a false EXIT. Nobody had run the backfill for Amal, OneSource, Onward, Caliber
or Ind-Swift, so they sat on a few days of our data while states/DMAs quietly rode Yahoo. It backfills
any tracked ticker under 60 rows that is present in the exchange file of ~120 days ago; a genuine new
listing is absent there, so it is skipped and never re-triggers nightly. The probe carries the well-stored tickers as a control, so a failed download can't make a
short name look newly listed. `backfill()` itself now also stores a weekend day when NSE published a
real file for it (it had skipped Sunday's Muhurat session for a name added the day after).
**Young listings: our bars now override Yahoo where we have them (09-Nov-2026).** Below
`MIN_BHAV_WEEKS`/`MIN_BHAV_DAILY_ROWS` the fetchers fell back to Yahoo WHOLESALE, so Rentomojo
(listed Sep-2026) sat a session behind NSE (Yahoo had no Sunday Muhurat bar). `signals._overlay_weekly`
(and the same overlay in `_fetch_daily`) keeps Yahoo only for weeks/days before our first stored one
(our first week can be partial, so Yahoo keeps it). Yahoo's weekly rows are Monday-labelled, ours
W-FRI, so they're mapped to the Friday before merging. After it: digest vs NSE file = Rs 0 on all
three books. **Telegram coverage for Vishal-only holdings:** since 30-Nov-2026 they go to his own
"Vishal Portfolio Alerts" group (-5218769622) automatically, a new buy included (see `route_group`).
The 13 "so alerts reach the group" rows were removed from Lakshmi's watchlist that day (backup
`outputs/watchlist_pf2_backup_2026-11-30.json`) — don't re-add Vishal holdings there for coverage. NOTE: Lehar is held by two people under two identifiers (XBOM:532829 =
Vishal, XBOM:LEHAR = Abinaya) — different portfolios, so not a duplicate.

## The benchmark (Lakshmi's rule: beat the index by 2-5+ pts or stop)
> **UPDATE 04-Sep-2026: the benchmark is the EXACT Nifty Smallcap 250** ("SMA 250
> is the index" — Vishal). NSE's `ind_close_all` daily file WORKS AGAIN (the
> paragraph below predates that): `NIFTYSMLCAP250.IDX` is tracked in
> `bhavcopy.INDEX_TRACK`, backfilled 137 days, stored nightly by the WORKER's
> bhavcopy block (not just the GitHub cron). Digest chain: exact SC250 → HDFC/MO
> 250-ETF proxies → SC100; Yahoo ^CNXSC (wrong index, stub-prone) is no longer
> consulted; any candidate whose newest row is >7 days old is skipped (depth ≠
> life), and the email discloses in amber when the index level walks back from
> the snapshot date. Learned the hard way: the 04-Sep digest printed index
> -0.15% (SC100, Fri→THU because the skipped 20:00 job left today's row
> missing) when the true SC250 week was -0.08% and the DAY was +0.20%.

NSE discontinued public access to exact Nifty Smallcap 100 daily data
(their legacy `ind_close_all` CSV is dead — confirmed via uniform 404/503
across ~500 dates). Yahoo's `^CNXSC` returns either nothing or a useless
1-day stub. **Resolution: use HDFCSML250.NS / MOSMALL250.NS (Smallcap 250
ETFs) as a proxy**, priced via the normal daily bhavcopy job (no extra
fetch cost). Lakshmi signed off on this substitution. The digest computes
a **shadow portfolio**: replay the real cashflows (same dates, same rupees)
into the ETF instead of the actual stocks, XIRR that, subtract from real
XIRR = alpha. Handles partial index history (buys older than the series)
by approximating at the earliest available level — this UNDERSTATES alpha,
which is the conservative/safe direction. The email always labels which
benchmark source won (exact index / HDFC ETF / MO ETF) — never silently
switch sources without disclosure.

## Schedule
> **PRIMARY RUNTIME IS `worker.py` ON RENDER (23-Jul-2026).** Live checks every 60s
> (market hours) + NSE filings every 3 min + BSE filings every 2h (08:30–23:00 IST)
> run on the always-on worker, because GitHub's scheduler dropped whole mornings.
> The GitHub Actions crons below still exist as a BACKSTOP + the nightly data jobs;
> dedup (entry_alert_log / filings_seen) means worker + Actions can't double-alert.
> Actual GitHub cron times (converted from `.github/workflows/alerts.yml`, off-peak
> minutes to dodge lag): states ~09:12 & 09:42 then hourly to 15:12 IST; filings-nse
> every 15 min 08:38–22:23; filings-full (incl BSE) every 2h 10:10–22:10; deals 21:15;
> eod-entries 20:20; bhavcopy 20:00; exit-audit 20:30; calendar Mon 09:00; digest Fri 21:00.
> Dispatch tick-boxes: bhavcopy-backfill, delivery-backfill, index-backfill,
> send_digest_now, run_filings_now, run_symbol_check, run_fast_poll_now, dry_run.

> **GitHub scheduler caveat (learned 22-Jul-2026):** Actions cron is best-effort —
> runs get DELAYED or DROPPED at high-load minutes (`:00/:15/:30/:45` and the top
> of the hour). Alerts once landed at 11:15 instead of 09:15 because of this. All
> market-hours crons are therefore on ODD, spread-out minutes (fast-poll
> :03/:18/:33/:48, states :42, filings-nse :08/:23/:38/:53). This REDUCES lag but
> GitHub gives NO timing guarantee — the only way to guarantee market-open-sharp
> alerts is an always-on worker (Render background worker, not GitHub cron).
- Hourly, 9:45–15:45 IST, Mon-Fri: flowchart states + volume spikes (2x
  pace-adjusted). NOTE (21-Jul-2026): entry/add-zone alerts NO LONGER ride this
  hourly job — see the two dedicated modes below.
- **Every 15 min, market hours (`fast-poll`)**: LIVE mainboard entry/add-zone
  alerts, ~1-min latency (Lakshmi: alert speed = the app's core value). Each run
  loops ~16 min (relaunched by cron, so a crash self-heals). Design is storm-safe:
  `signals.daily_entry_levels` computes the 10/21-DMA ONCE per launch, then only a
  cheap live quote (`alerts._live_quotes`, Yahoo) is fetched each ~60s cycle and
  run through the SAME deduped `check_holding_adds`/`check_watchlist_entries` via
  an injected `price_fn`. SME names are SKIPPED here (no live feed).
- **10-week EMA touch (`alerts.check_wema_touch`, Lakshmi 22-Jul-2026)**: fires when
  a HOLDING arrives at its 10-week EMA — the weekly-system trend line he acts on.
  Level from `signals.weekly_ema10` (same weekly bars as the flowchart, so SME
  rides bhavcopy), computed ONCE per poller launch. Rides the same cadence as
  entries: mainboard live (~1 min), SME in the evening pass. Dedup kind W10EMA.
  **It is an EVENT, not a state:** price must be at/through the line NOW *and*
  have closed clearly above it previously. Plain proximity fired on 19 holdings
  in one day (the 10wEMA is a slow mean-reversion line stocks loiter around);
  requiring the approach cut it to 8 real arrivals. Don't "simplify" that away.
- **5-day EMA touch (`alerts.check_ema5_touch`, Lakshmi 02-Aug-2026)**: WATCHLIST-only
  fast-momentum timing — a name that TOUCHES its 5-DAY EMA and JUMPS. Same cadence
  (mainboard live ~1 min via `fast_cycle`; SME + final pass in `run_eod_entries`),
  `ema5` added to `signals.daily_entry_levels`, dedup kind EMA5. **The 5-EMA is
  faster than the 10wEMA — price hugs it DAILY — so an even stricter EVENT gate:**
  fires only when (a) the day's LOW reached the 5-EMA (dipped), (b) CMP closed
  **≥`JUMP_MIN`=1% ABOVE** it AND up on the day (a real bounce, not just holding),
  AND (c) CMP > 21-DMA (uptrend). A plain proximity/hold gate fired on 6/15
  watchlist names in one day; the 1% jump gate cut it to 4 decisive bounces.
  `JUMP_MIN` is the tuning knob (lower = more alerts). Don't drop the dipped/jumped/
  uptrend trio — that's what keeps this off nearly-every-trending-stock-daily. The
  **watchlist dashboard also shows a `% vs 5DMA` column** (02-Aug-2026) next to
  10/21 — `signals.daily_entry_state`/`entry_states_for_watchlist` carry it (the
  alert is Telegram; this is the on-screen view Lakshmi expected to see).
- **WATCHLIST ALERTS ARE 21-DMA ONLY (Vishal 07-Dec-2026, both groups):** *"5,10 ema touches
  for watchlist stocks not needed.. only 20 is enough"* (he confirmed "21"). Switched OFF, not
  deleted: `alerts.WATCHLIST_TRANCHE1_ALERTS = False` (the 10-DMA "1st tranche" zone alert) and
  `alerts.WATCHLIST_EMA5_ALERTS = False` (the 5-day EMA bounce above). Each prints one "is OFF"
  line per process. Still firing for watchlist names: the 21-DMA zone, target price, support.
  The 08:45 morning message keeps its Holdings section on the 5/10-DMA, but its **Watchlist
  section now shows the 21-DMA level** (names from `MORNING_NEAR_PCT` above the line to
  `TOUCH_BAND` below it). Dashboard columns (% vs 5/10/21) are unchanged. Side effect: a 10-DMA
  touch no longer uses up the day's ZONE dedup, so a 21-DMA touch later that day still alerts.
- **States + risk stops moved to ONCE DAILY, evening (Lakshmi 15-Aug-2026)**: he
  wants state changes and stop-losses once a day, not hourly/per-minute. `states`
  cron is now a single **~20:47 IST weekday** run (was hourly 09:12–15:12 plus a
  09:42 second shot) and `check_risk_stops` was REMOVED from `fast_cycle` — it now
  runs only in `run_eod_entries` (20:20). **Why evening:** after bhavcopy (20:00)
  so SME/BSE names price off official exchange files; on SETTLED closes, which is
  also methodologically right since `peak` is a max of CLOSES; and every false EXIT
  we have fixed (HFCL, CWD, Time Technoplast) came from intraday or stale bars, so
  removing intraday evaluation removes a whole class of false signal. The rhythm is
  **evening = decide, morning = execute** — the 08:45 levels digest gives the prices
  to act on next morning. NOTE: when changing a cron, the job's `if:
  github.event.schedule == '...'` MUST be updated to match or the job silently never
  runs (nearly shipped exactly that here).
- **Watchlist SUPPORT alerts (`alerts.check_support_touch`, Lakshmi 15-Aug-2026)**:
  fires when a WATCHLIST name trades within `SUPPORT_NEAR_PCT`=2% of either level
  from `signals.support_levels`: **minor** (lowest daily low of the last
  `MINOR_SUPPORT_DAYS`=25 bars — the near-term shelf, kind SUPMIN) or **major** (the
  WEEKLY swing-pivot `support` the flowchart already computes — the structural
  floor, kind SUPMAJ). Both reported when both are in range; separate dedup kinds so
  neither suppresses the other. Unlike `check_ema5_touch` this is deliberately
  PROXIMITY, not a dip-and-jump event — he wants to place a limit order as price
  APPROACHES support, not after the bounce. Rides the live poller + the evening EOD
  pass (the only pass for SME watchlist names). **Expect these to be QUIET in a
  rising market by design** — measured 15-Aug-2026, all 6 watchlist names sat
  13–55% above support. Shallow pullbacks are already covered by the 10/21-DMA ZONE
  alerts; these are the DEEP-support ones.
  - **LEVELS ARE NOW MANUAL, entered per stock on the watchlist (Lakshmi 16-Aug-2026).**
    They were originally DERIVED (minor = lowest daily low of 25 bars; major = the weekly
    5-week CENTERED swing-pivot low from `compute_indicators`). He asked how that worked
    and concluded it *"might not make sense to predict it easily for different stocks"* —
    correctly: on HFCL those rules put **major (₹193.92) ABOVE minor (₹181.05)**, because
    a lone intraday wick set the minor and no weekly close ever confirmed it. Defensible
    per-rule, nonsense per-chart. He reads the chart, he types the level.
    **`alerts.SUPPORT_ALERTS_REQUIRE_MANUAL = True`: a blank level is SILENT — there is NO
    fallback to the computed value.** An alert at a level he doesn't believe is worse than
    no alert and would train him to ignore the channel (House Rule #2). Flip the flag to
    False to restore auto-firing. `signals.support_levels()` survives only as an on-screen
    SUGGESTION under the edit form — shown as text and deliberately NOT pre-filled into the
    input, because an auto value sitting in a box gets saved by accident and then looks
    like a level he chose — and is labelled "auto-derived" in `thesis.py`.
    `alerts.manual_support_levels()` reads them in ONE query per run (cheaper than the old
    per-ticker history fetch) and logs loudly + returns {} if the migration is missing, so
    the worker degrades to silence, never a crash. `SUPPORT_NEAR_PCT` moved to `signals.py`
    so the dashboard can show the same number without importing the alert engine into the
    512 MB web service. Dashboard gains `Minor Sup` / `Major Sup` + % distance columns.
    **Needs a one-time migration:**
    ```sql
    alter table watchlist
      add column if not exists support_minor numeric,
      add column if not exists support_major numeric;
    ```
- **Windows console encoding (16-Aug-2026):** `alerts.py` now reconfigures stdout/stderr to
  UTF-8 at import. Its log lines are full of ⚠️/emoji and most exist to explain a FAILURE —
  under Windows cp1252 the `print()` inside an `except` raised UnicodeEncodeError and turned
  a *handled* error into an unhandled crash, losing the diagnostic it was written to give
  (House Rule #3). Found when a correctly-caught "column does not exist" error killed a local
  dry-run. Render is UTF-8, so this only ever bit local runs — which is exactly where
  `dryrun.py` lives.
- **Board-meeting NOTICES render as calendar items (Vishal 12-Oct-2026).** E2E's "Board
  Meeting to be held on 16-Oct to consider Unaudited Financial results" went out as a
  plain 📢 headline and read like the results themselves, unsummarised (it is an XBRL
  prior intimation — no PDF, nothing to summarise). `alerts._upcoming_meeting` (=
  `_parse_board_meeting` minus any "Outcome of…" headline, since an outcome filed on the
  meeting day parses as a today-dated meeting) → `_calendar_body`: "📅 <co> — Results:
  board meeting on Fri 16 Oct · Notice only, no numbers yet", original headline echoed
  below. Same-day notices drop the "on that day's 08:30 brief" line (the brief has gone).
  Outcomes and the results PDFs keep the normal 📢 format + summary.
- **Morning 5/10-DMA order levels (`alerts.run_morning_levels`, Lakshmi 11-Aug-2026)**:
  ~08:45 IST **weekdays** (it exists to place orders — pointless Sat/Sun), ONE Telegram
  message listing Lakshmi+Abinaya HOLDINGS (📌) and WATCHLIST (👀) names that are
  **trending up AND sitting on the 5/10-day EMA** — with the **rupee levels** to place
  morning limit orders at. His words: *"send a digest of ema 5/10 in the morning so that
  it sends us the price for us to place orders, it is just kissing and moving up."*
  **Deliberate exception to the dashboard %-only rule** (22-Jul-2026: dashboard shows %
  distance, never the ₹ level) — here the ₹ LEVEL IS the deliverable, so both are shown.
  Don't "fix" it back to percent-only. Levels come off COMPLETED daily closes
  (`signals.daily_entry_levels`), which is the right pre-open reference — today's bar
  doesn't exist yet. Gates: uptrend (close > 21-DMA, same gate as `check_ema5_touch`)
  AND within **`MORNING_NEAR_PCT`=1.5%** of the 5- or 10-DMA. **The 1.5 matters:** the
  first cut used 3.0 and listed 26+ names — in a trending market most stocks sit within
  3% of those lines, so it was noise not an order list. Sorted nearest-first, capped at
  `MORNING_MAX_PER_SECTION`=12/section with the overflow count DISCLOSED (no silent
  truncation). Silent when nothing qualifies. Dedup marker in entry_alert_log
  (ticker `__morning_levels__`, kind LEVELS). Test: `python dryrun.py morning-levels`.
  **Shipped broken, fixed 12-Aug-2026 (Lakshmi got nothing on day one):** the worker
  guard reused the variable name `levels_day`, which the FAST-POLL level cache already
  sets at 08:30 (`_within(now, FILINGS_OPEN, MARKET_CLOSE)`). By 08:45 the `!= today`
  test was therefore already satisfied and this digest never ran — not once. Renamed to
  `morning_levels_day`. **Lesson: a once-per-day guard is only as good as its variable
  being unique — grep the worker for the name before adding a new daily block.**
- **Morning agenda brief (`alerts.run_morning_brief`, Lakshmi 02-Aug-2026)**: ONE
  Telegram message ~08:30 IST listing Lakshmi+Abinaya names with a corporate
  event (board meeting → results/dividend/fund-raise) scheduled TODAY — HOLDINGS
  (📌) and WATCHLIST (👀) in separate marked sections — forward-looking 'what's
  coming today' so he plans the session. Board-meeting PRIOR
  INTIMATIONS ("Board Meeting to be held on <date>") are captured by `run_filings`
  (`_capture_event`/`_parse_board_meeting`) into the `scheduled_events` table as
  they arrive; the brief queries event_date==today. Runs on the WORKER (precise,
  once/day via `brief_day` guard, `_within(...,weekends=True)`) + a dedup marker
  in entry_alert_log (ticker '__morning_brief__') so it can't double-send. SILENT
  when nothing's due. **Populates FORWARD only** — meetings intimated before this
  shipped aren't known (NSE's forthcoming-meetings API is datacenter-blocked, no
  backfill), so it fills in over ~1-2 weeks. **NEEDS a one-time table** (schema not
  in repo, per the Files table note):
  `create table if not exists scheduled_events (id bigserial primary key, ticker
  text not null, event_date date not null, event_type text default 'board_meeting',
  purpose text, headline text, source_date date, created_at timestamptz default
  now(), unique (ticker, event_date, event_type));`
- Dashboard shows **% distance** to the DMAs/10wEMA, never the ₹ level (Lakshmi
  22-Jul-2026: "how far from the zone" is the decision; the rupee value isn't).
- **TRAILING STOP PAUSED (Lakshmi 16-Aug-2026)** — *"pause these alerts for the time
  being"*. `alerts.TRAILING_STOP_ENABLED = False` switches OFF only the 15%-off-peak
  alert (kind PEAK17). **The 10%-below-COST loss stop is untouched and still fires.**
  Set the flag back to True to resume — threshold, message and dedup key are all
  still in place, so it returns byte-identical (verified: same forced prices give
  0 trailing / 55 loss with the flag off, 55 / 55 with it on). `check_risk_stops`
  PRINTS one line every run saying the trailing half is paused — a stop-loss that
  silently stops working is the most dangerous kind of dead alert, so "why didn't I
  get a trailing stop?" must always have a visible answer in the log.
- **Risk / stop alerts (`alerts.check_risk_stops`, Lakshmi 21-Jul-2026)**: fires
  when a HOLDING is ≥10% below cost (loss stop, per each holder's own cost) OR
  ≥15% off its ~6-month peak (trailing stop, tightened from 17% 23-Jul-2026; peak = `signals.daily_entry_levels`
  "peak", max close over PEAK_LOOKBACK=126d). Rides the SAME cadence as entries:
  mainboard live (~1 min) in the fast poller, SME + backstop in the evening eod
  pass. Dedup kinds STOP10 / PEAK17 in entry_alert_log. The fast exit-side signal
  the weekly flowchart EXIT can't give (it only re-evaluates weekly).
- **21:15 IST (`deals`)**: NSE bulk/block deals in stocks you hold or watch
  (EOD data; evening-only by nature). Portfolio-scoped, deduped via filings_seen.
- **20:20 IST after bhavcopy (`eod-entries`)**: entry/add pass off EOD closes for
  ALL names — the ONLY entry check for SME (Lakshmi: SME at day-end is fine) plus
  a final mainboard pass. Dedup (entry_alert_log) means the evening pass never
  double-alerts a mainboard name the live poller already caught.
  Latency ceiling honesty: GitHub cron can lag; SME is EOD-only (no free intraday
  feed — the bhavcopy blind spot). If Yahoo's mainboard live path proves flaky,
  the insurance is a paid feed (Dhan ₹499/mo, 24h auto-refresh token, or TrueData
  stable key) swapped into `_live_quotes` only — nothing else changes.
- 10:45 & 14:45 IST: exchange filings + AI summaries (Claude reads the PDF
  natively — handles scanned docs; capped at 10 summaries/run, 20MB/PDF)
- Daily 20:00 IST: bhavcopy + delivery + fundamentals
- Daily 20:30 IST: exit audit (30/60/90-day post-sale price checks)
- **WEEKLY DIGEST NOW RUNS ON THE RENDER WORKER (28-Aug-2026).** GitHub's scheduler
  dropped the Friday digest outright — Vishal got no email, and there was no
  `digest_history` row for 28-Aug at all, i.e. the job never started (the digest itself
  was healthy: a dry-run reconciled to Rs 0 / 0.04% and produced both emails). Same
  best-effort behaviour that moved the live alerts onto the worker in July.
  `worker.py` now runs it **Friday 21:00–23:30 IST, retrying every 30 min** until it
  succeeds (so a transient failure, or a reconciliation block that gets fixed, still
  lands). GitHub keeps a **BACKSTOP at 22:30 IST** (`0 17 * * 5`, was `30 15 * * 5`).
  **Double-send is impossible:** both call `alerts.run_digest_if_due()`, which skips when
  a `digest_history` snapshot already exists for today for every portfolio — the same
  dedup principle as `filings_seen`. Because the snapshot is written only on a SUCCESSFUL
  digest, a blocked run correctly leaves the guard open so the next attempt retries.
  CLI: `python alerts.py digest-if-due` (the raw `digest` mode still force-sends).
  **THE WORKER NEEDS `RESEND_API_KEY` + `DIGEST_EMAILS` IN ITS RENDER ENV.** Its original
  env had only SUPABASE/TELEGRAM/ANTHROPIC, so on the first Friday it ran the digest it
  posted the Telegram teaser and delivered NO EMAIL. Worse, it stored the snapshot anyway
  and the dedup guard concluded "already sent", which would have suppressed the 22:30
  backstop too.
  **Dedup is therefore keyed on DELIVERY, not on the snapshot** — `entry_alert_log`
  ticker `__digest_email__`, written only after `send_email` returns True. The snapshot
  proves the digest was COMPUTED; only the marker proves someone received it.
  `send_email` returns False and never raises, so its result MUST be checked — this is the
  same class of bug as `send_telegram`'s documented return-False contract.
  The manual `send_digest_now` tick-box FORCE-sends (bypasses the guard): a human pressing
  the button means "send it now", and the guard would otherwise refuse the rescue.
  **Re-send ONE book only (25-Sep-2026):** `python alerts.py digest vishal` (or
  `lakshmi`) / tick-box `send_vishal_digest_now`. Exists because Vishal enters trades
  AFTER the Friday email has gone out and wants his regenerated without re-sending
  Lakshmi's. A partial re-send never writes `__digest_email__` (that marker means the
  whole week reached everyone) but DOES upsert that book's `digest_history` snapshot
  for Friday, so next week's WoW compares against the corrected book. Can be triggered
  headlessly from Vishal's PC via the GitHub REST `dispatches` endpoint using the token
  `git credential fill` returns (no `gh` CLI installed).
- **Per-book delivery markers (13-Nov-2026).** The single `__digest_email__` marker was
  all-or-nothing: Abinaya's book was blocked by the reconcile guard, so every 30-min retry
  re-sent Vishal's delivered email while Lakshmi's never went. Each book now writes
  `__digest_email_<book>__` on delivery and `run_digest_if_due` skips a delivered book; the
  whole-week marker is still written when both are out. Tick-box `send_lakshmi_digest_now`
  re-sends that book only. The Telegram teaser now goes only after its email is delivered.
  **The blocked book's cause: SOLD-then-BOUGHT-BACK names have a price hole** (sold = out of
  the tracked universe, so storing stops). Abinaya re-bought Alembic Pharma + Windlas after
  the 20:00 store and they were valued at early-October closes. `bhavcopy.fill_gaps` (inside
  `backfill-new`, and alone as `python bhavcopy.py fill-gaps`, which the worker and the GitHub
  digest job run just before the digest) fills any name whose newest row is >4 days behind the
  latest file or whose two newest rows are >7 days apart, if that file shows it trading.
- **Digest add-ons (Vishal 12-Oct-2026, "for the weekly debrief")** — three boxes built
  by pure helpers in alerts.py (`_digest_fy_box`, `_digest_scorecard_box`,
  `_digest_sales_box`), each wrapped so a failure omits the box, never the digest:
  (1) **🎯 Financial-year progress** at the TOP — per book FY return, this week's move,
  the FY return at the last 4 snapshot Fridays → now (`fy_tracker.compute` at each
  `digest_history` value), index same period, target status / growth mode. (The per-book
  FY block inside each section stays; Vishal hadn't spotted it there.)
  (2) **💼 Sales this week** — from REALISED (so a sale with no journal entry still shows,
  flagged "no reason logged" in amber): sold on, qty, sold at, the week-end close
  (`alerts._sale_close`: our row for the newest stored day, else that day's exchange file.
  A sold name drops out of the nightly store, so plain `close_on` returned a STALE close
  labelled as the week-end one; 05-Dec-2026 Astra showed 02-Dec's ₹1,716.80 as "Close 04
  Dec" and Sakar a 27-Nov close), since-sale % (green = fell
  after the sale), P&L on the trade, journal reason + notes. The old one-line "sold @"
  entries left the journal box, which is now "📓 Exit audits" (30/60/90-day verdicts).
  (3) **🧮 Trading scorecard** — `metrics.trade_stats` on FY closed trades. Avg win/loss
  show % AND rupees because Win ÷ loss is RUPEE-based: 36.9%/8.2% = 4.5 visibly
  disagreed with the ₹ ratio 3.4× until both were shown. `_fmt_rs` prints exact rupees
  under ₹1L (Vishal's trades rounded to "₹-0.0 L" in lakh form).
  Preview without sending: scratchpad `digest_preview.py` pattern — ALERTS_DRY_RUN=1,
  monkeypatch `alerts.send_email` to write HTML, `DIGEST_RECONCILE_MODE=warn` on a
  weekday (mid-week live prices legitimately disagree with the exchange file).
- **Friday 21:00 IST**: weekly digest (moved from Sunday per Lakshmi's
  request — he plans portfolio strategy on Saturdays)
- Manual tick-boxes on `workflow_dispatch`: bhavcopy-backfill,
  delivery-backfill, index-backfill, send_digest_now, run_filings_now,
  run_symbol_check (diagnostic — tests all tracked symbols against the
  last completed trading day's real files in ~2 min, use this BEFORE any
  long backfill)

## Vishal's US book — portfolio 4 (started 24-Sep-2026, Phase 1 shipped 26-Sep-2026)
Vishal began buying US stocks through **Alpaca (via INDmoney US)** — mostly Nasdaq-100 /
S&P-100 names, 20-25% smaller companies. **Benchmark = Nasdaq 100 (QQQ proxy)**, his
call: "Russell 2000 might not make sense" for a mega-cap-heavy book. Lakshmi's and
Abinaya's books are untouched; US news/alerts will go to a SEPARATE Telegram group.
**Design: one portfolio = one market = one currency.** `portfolio_id 4 = "Vishal · US"`
appears in his login's portfolio switcher; every table is already portfolio-scoped, so
isolation is by construction. `app.US_PORTFOLIOS`/`PF_CURRENCY` drive `cur()` ("$"),
`fmt_inr`/`fmt_inr_compact` (USD → $1.2K / $1.23M) and `qty_fmt()` (4-dp fractional —
Alpaca fills fractions, e.g. 1.21285603 AMZN). Stock names are `COMPANY (XNAS:SYM)` /
`(XNYS:SYM)`; `extract_yf_ticker` returns the BARE Yahoo symbol, and **"no dot in the
ticker" is how the app recognises a US name** (`is_us_ticker`). `fetch_live_prices`
judges each name on ITS exchange's clock: `market_is_open_us` /
`last_expected_close_date_us` (America/New_York, 09:30–16:00 = 19:00–01:30 IST summer
/ 20:00–02:30 winter). Exchange pickers offer NASDAQ/NYSE on the US book.
**Seeded from the Alpaca order report** (7 holdings, 9 fills, $2,492.50 stock +
$7.48 commission = the report's $2,499.98). Prices stored EXCLUDING commission (as the
report prints them); commission is itemised per fill in the transaction note — so US
charges can be EXACT later, not estimated. `charges.PF_BROKER[4]="alpaca"` returns
ZERO for now (an INR statutory formula on USD trades would be a wrong number).
**Fenced off:** `alerts.get_holdings` EXCLUDES `US_PORTFOLIOS` — the India engine
(IST windows, `(XNSE:` regexes, Screener, bhavcopy, INR digest) must never touch a
Nasdaq name until its US twin exists. `PF_GROUP[4]="vishal_us"` routes to the **"US Portfolio Alerts" supergroup,
chat_id -1004304585068** via `notify.chat_for_group("vishal_us")` (env override
`TELEGRAM_CHAT_ID_US`; a chat id is not a secret). Connection test sent 26-Sep-2026
via the `telegram_test_us` tick-box; `list_telegram_chats` discovers new group IDs. The digest ignores pf4 (group filter). Delivery %/fundamentals show "—" for US.
**Verified 26-Sep-2026:** Yahoo live quotes, weekly states and 10/21-DMA zones all
resolve for AMZN/AVGO/GOOGL/MSFT/MU/NVDA/RKLB from a local IP. Day-one flowchart:
AVGO + RKLB = EXIT, AMZN + GOOGL = BE CAUTIOUS (same TheWrap rules, unchanged
thresholds).
**PHASE 2a — PRICE LAYER + ALERT TWIN (shipped 26-Sep-2026).**
- **`usprices.py`** stores Yahoo daily bars for every US holding/watchlist name into
  `sme_daily_prices` under the BARE symbol, so `signals` is own-data-first for US names
  with NO flowchart changes (verified: NVDA 105 weekly / 260 daily bars from our table).
  Cross-checks each stored close against **Finnhub's** independent quote (sample size
  always reported) and Telegrams findings to the US group. **Stooq is behind a
  JavaScript challenge** (same wall as BSE's API) and **Finnhub candles are premium** —
  so Yahoo bars are the EOD source; if Render's IP ever blocks them the health check
  says so and GitHub's 07:10 cron (different IP) backstops. Yahoo bars are
  split-ADJUSTED at write time (unlike bhavcopy) — a split AFTER rows were stored
  leaves a step the gap detector flags; register it in `CORPORATE_ACTIONS` as usual.
  Backfilled 2y (3,514 rows, 7/7). Worker block 07:00–09:30 IST Tue–Sat (the morning
  after the US close; Sat stores Friday). CLI: `check | health | quotes | store |
  backfill`; tick-boxes `us_check`, `us_backfill`.
- **Alert engine = the SAME `alerts.py` under a MARKET CONTEXT.** `alerts.set_market
  ("US")` makes `get_holdings`/`_wl()` (every watchlist read now goes through it) return
  only `US_PORTFOLIOS`, `_live_quotes` use Finnhub, `_cur()` put `$` in messages, and
  `chat_id_for_group("vishal_us")` resolve to the US group via `notify.chat_for_group`.
  The check_* functions, dedup keys (group `vishal_us`, alert_state per portfolio) and
  thresholds are untouched. **Always switch in try/finally** — a leaked "US" context
  would make the next Indian pass see the wrong book. CLI: `python alerts.py us-eod`
  (states + EOD entry/stop pass) and `us-fast-poll`. Worker: US levels computed once
  per NY session, `fast_cycle` every 60s while `usprices.market_is_open()` (NY clock,
  19:00–01:30 / 20:00–02:30 IST); `us-eod` runs right after the 07:00 store (the US
  equivalent of the 20:47 states + 20:20 eod-entries). Dry-run verified 26-Sep-2026:
  7 state changes + 1 add-zone (GOOGL at its 21-DMA) routed to chat -1004304585068,
  context reverted to IN (85 holdings) afterwards. First real run will announce all 7
  states (alert_state is empty for pf4) — expected, same as India's day one.
  Thresholds are still India's (see 2b-6 below): expect over-firing until measured.
**PHASE 2b-i — FILINGS + EARNINGS DATES (`usfilings.py`, shipped 26-Sep-2026).**
Source = SEC EDGAR's per-company submissions JSON (`data.sec.gov/submissions/CIK##.json`,
official, free, every form incl. insiders' Form 4). **EDGAR 403s a generic User-Agent** —
it must read "Name contact@email" (`SEC_USER_AGENT` env to set Vishal's own); <= ~8
req/s (`_sec_get` paces). Ticker→CIK from `company_tickers.json`, cached 7 days in
`.cache/`. **Blacklist, not whitelist** (India's lesson): `ROUTINE_FORMS` (144, S-8, Form
3/5, FWP, 424B2/3, 13G/A ...) are skipped, everything else alerts. **Form 4 is PARSED
from the XML — no model**: owner, role, BUY/SELL, shares, avg price, $ value, % of
holding, shares after; award/exercise/withholding codes (A M F G ...) are routine.
**8-K** item codes decoded (`ITEM_LABELS`: 2.02 results ⭐, 4.01 auditor change 🚨,
4.02 restatement 🚨, 5.02 officer change ...) + a Haiku gist of the document text
(temperature 0, `MAX_GISTS_PER_RUN`=6, `MAX_DOC_CHARS`=14k). 10-Q/10-K/13D/G/S-3 = ⭐
headline + link.
**8-K gists read the EX-99.1 EXHIBIT (fixed 29-Oct-2026, Vishal).** Before the fix, every US results alert said "results announced, figures not disclosed". The 8-K primary document is a cover page; the numbers live in the attached press release, which `usfilings.exhibits()` now finds from the filing index (`{acc}-index.htm`, type EX-99.x).
- **Inputs:** cover (4k chars) + EX-99.1 (30k chars, about $0.01 a gist on Haiku).
- **Item 2.02** gets a typed results template: Period / Revenue / Op income / Net income / EPS / Key driver / Guidance / Take. Numbers are QUOTED from the release, never computed (House Rule #2).
- **iXBRL `<ix:header>` is stripped.** It had filled Microsoft's text budget with raw tags.
- **Refusal guard:** a "NONE" or "I cannot…" reply is dropped instead of being sent as the summary.
- **Verified** on MSFT (results + 8.01), GOOGL and INIO: every figure appears verbatim in the release. Dedup = `filings_seen` fingerprint `us|<accession>` (same table as
India; marked seen only AFTER a successful send). Earnings brief = Finnhub calendar,
next 7 days, once a day 18:30 IST (marker `__us_earnings__`). Worker: EDGAR poll every
15 min, 7 days; GitHub cron `27 * * * *` hourly backstop; tick-box `us_filings_now`.
CLI: `check` (read-only) / `run` / `earnings` / `audit`. Verified 26-Sep-2026: parsed
NVDA's GC selling 30,460 sh (~$6.8M) from Form 4; MU earnings 30-Sep flagged.
Routing: `notify.chat_for_group("vishal_us")`. Sends happen only from the worker /
GitHub (ANTHROPIC + TELEGRAM creds there); local runs print.
**PHASE 2b-ii — FUNDAMENTALS (`usfundamentals.py`, shipped 26-Sep-2026).** SEC XBRL
`companyfacts` (official, free, ~4 MB JSON per company, cached 20h in `.cache/`). Python
picks quarterly values, derives Q4 = fiscal year − Q1..Q3 (10-Ks report only the year),
computes QoQ/YoY, OPM, TTM, EPS, P/E, market cap (price × dei shares), P/B, ROE, ROCE
(= op income TTM / (equity + LT debt)) and upserts `fundamentals_daily` — the SAME table
the dashboard reads, so the US columns light up with no app change. **UNITS: for US rows
the `*_cr` columns hold US$ BILLIONS** (market cap / revenue / EBITDA) and book_value is
$ per share — the US holdings tab captions this. Gotchas coded in: (a) **concepts go
stale** — MSFT's `Revenues` ends in 2010, it now files
`RevenueFromContractWithCustomerExcludingAssessedTax`, so `_pick` chooses by data
RECENCY, never list order; (b) entries without a `frame` are YTD cumulatives;
(c) **cash-flow items (D&A) are YTD-only** — Q2..Q4 are derived as differences between
consecutive cumulatives sharing a fiscal start; (d) fiscal years differ (NVDA Jan, MSFT
Jun) — everything keys off END DATES; (e) entityName identity check vs the SEC title;
(f) MSFT/GOOGL/AVGO file NO combined D&A tag (AVGO's last is 2018) — when the combined tag
is >200 days staler than revenue, D&A = `Depreciation` + `AmortizationOfIntangibleAssets`
(depreciation alone understates EBITDA = the conservative direction); (g) Alphabet has
no dei share total in companyfacts (multi-class) — shares fall back to
`CommonStockSharesOutstanding`, then diluted weighted-average; negative-base YoY = blank
(RKLB). All 7 names carry market cap + EBITDA after these fallbacks. Runs
nightly after the US price store (worker + GitHub `usprices` job). CLI: `python
usfundamentals.py NVDA` prints the table; `update` stores. Verified 26-Sep-2026: NVDA
TTM rev $303B / OPM 65% / P/E 28; MSFT $332B / P/E 29; RKLB loss-making → no P/E.
**PHASE 2b-iii — US WEEKLY DIGEST (shipped 04-Oct-2026).** `alerts.run_us_digest` =
the SAME `_digest_for` under `set_market("US")`: dollars (`_fmt_l` is market-aware),
the US Telegram group for the teaser, and **`asof=last_friday()`** — it runs SATURDAY
morning IST (after the 07:00 US price store; GitHub backstop `20 3 * * 6` = 08:50 IST)
but is computed, dated and snapshotted as of FRIDAY, so the US week is Friday-to-Friday
like India's. **Benchmarks: PRIMARY = Nasdaq 100 via QQQ** (`US_BENCH_PRIMARY` — the
weekly alpha bar and the shadow-portfolio XIRR measure against it) **+ the Nasdaq
Composite (`^IXIC`) as a second row** in the weekly box with its own alpha (Vishal:
"compare the QQQ and also the Nasdaq"). Both stored nightly by `usprices.store`
(`US_INDEX_TRACK`), 2y backfilled, read via `alerts._own_series` (7-day staleness skip).
Own delivery marker `__us_digest_email__` (never the Indian one); tick-box
`send_us_digest_now` force-sends; CLI `python alerts.py us-digest[-if-due]`.
**Young-book guard (04-Oct-2026):** a book <90 days old prints "annualised figures are
not meaningful yet" instead of an XIRR trend/alpha verdict — the 9-day-old US book had
annualised +2.1% into "XIRR 162.5%, alpha +116 pts", arithmetically right and useless.
Dry-run verified: reconciles $2,544 vs $2,544, QQQ 501 days, teaser to -1004304585068,
market context reverted to IN. First real send = Saturday 10-Oct (this week sets the
WoW baseline). Preview: `outputs/us_digest_preview.html`.
**US BOOK UPDATED 04-Oct-2026 from the full Alpaca order report (2019→04-Oct):** 14
new fills applied via `db.buy_more`/`add_holding` under `db._active_pf = lambda: 4`
(bare-mode default is pf1 — ALWAYS patch it for US scripts). 11 holdings now (added
NBIS, TSLA, META, AAPL); total $5,932.13 stock + $17.81 commission = $5,949.94 vs the
report's $5,949.96 (fractional-fill rounding). Guarded against double-apply by asserting
the seeded quantities first. Execution times in the report are IST — 01:24 AM IST on
02-Oct is the 01-Oct New York session. **Nebius (NBIS) is a foreign private issuer:**
annual 20-F only, RUB history from the Yandex era, no quarterly XBRL — `usfundamentals`
stores its MARKET CAP only and leaves P&L columns blank (FY2025 revenue would be nine
months stale for a company growing several-fold). Prices/filings/alerts cover it fully.
**PHASE 2b-iv (not built):** (6) re-tune alert thresholds — mega-caps hug their DMAs
far more tightly than Indian smallcaps, so `MORNING_NEAR_PCT` 1.5%, the 1% jump gate,
2% support band and 2× volume bar will over-fire; measure a week, then tighten. No
delivery-% equivalent exists in the US (short interest is the nearest cousin —
skipped). `FINNHUB_API_KEY` is in local secrets + GitHub; **Render worker still needs
it added by hand** (Vishal, Environment tab) or the US poller logs "FINNHUB_API_KEY
missing" every cycle and prices nothing.

## Trade journal + exit audit loop
Mark-as-Sold asks for an exit reason (EXIT signal / Profit booking / Thesis
broken / Override+notes). `exit_audit.py` checks price 30/60/90 days later,
sends a "saved X%" / "cost X%" verdict to Telegram. This is the system's
long-run self-scoring mechanism — treat it as sacred, don't let it silently
break.

## FIFO tranche accounting (`db.fifo_lots`, Lakshmi 19-Sep-2026)
His words: *"we buy the stocks in tranches... while selling it, the demat account
calculates it on a first-in, first-out basis... once it is sold, the averages
should also calculate again to reflect the right numbers."* Sells must be costed
against the OLDEST lots (as the demat does), and the surviving position's average
recomputed from the lots still held — not the stale blended avg.
- **`db.fifo_lots(holding_id)`** replays the holding's transaction trail (buys
  ordered by date; a price-0 buy is a BONUS lot) consuming sells oldest-first.
  Returns `(lots, covered)`; `covered` = trail net qty matches the live holding
  qty within 0.01. **If not covered, FIFO numbers would be fiction** — callers
  fall back to the blended average AND LABEL IT (`cost_method` in the sell note:
  `[FIFO]` vs `[AVG (trail incomplete)]` — House Rule #2, a wrong per-lot number
  is worse than an honest average).
- **`mark_as_sold`**: when covered, realised `amount_invested`/`purchase_cost` come
  from the consumed lots' actual costs and `buy_date` = the oldest consumed lot's
  date (so holding-days is per-lot true); on a PARTIAL sell the holding's
  `purchase_cost`, `amount_invested` and `buy_date` are recomputed from the
  SURVIVING lots. Sell transactions now carry `holding_id` (they didn't before —
  that was why 16 trails had drifted).
- **`update_holding` guardrail**: a direct quantity edit auto-inserts a matching
  buy/sell adjustment transaction so the trail always sums to the truth
  (`_log_adjust=False` for internal callers `buy_more`/`mark_as_sold`). Never
  bypass it — a silent qty edit is exactly what broke the trails the first time.
- **Trail REBUILD (20-Sep-2026)** from broker tranche exports: pf1 = INDmoney FY27
  transaction CSV, pf2 = Kite holdings-breakdown export, pf3 = Upstox tranche list.
  All 89 holdings across the 3 portfolios now have a covered trail (verified by
  read-back replay). Conventions used — reuse them for any future rebuild:
  shares bought BEFORE an export window get one "Opening lot" dated before the
  oldest row, priced at the BALANCING price so trail avg == book avg (buys-only
  trails) or at book avg (trails containing sells); when the trail OVERSHOOTS the
  held qty (sells predate the window) the oldest lots are FIFO-TRIMMED rather than
  inserting a fake sell — a synthetic sell would inject a phantom cashflow into
  XIRR. PGIL 1:1 bonus lots inserted at 0 cost, ex-date 11-Sep-2026 (pf1 65, pf2
  800). Shukra pf1 is held as `XBOM:524632` but trades in the INDmoney export as
  SHUKRAPHAR — mapped explicitly.
  Known residual diffs (deliberate, disclosed): pf2 PGIL trail avg 806.83 vs
  Kite's 804.00 (Kite's own FIFO of the 50 pre-bonus shares sold); pf3 WELCORP
  trail avg 806.61 vs book 865.08 — the TRAIL is the FIFO-correct number (1,300
  shares sold consumed the older, costlier lots); the holdings row was left at
  865.08 pending a check against Upstox before overwriting.
  A pre-rebuild backup of all 675 transaction rows exists in the session
  scratchpad (`transactions_backup_2026-09-20.json`).
- **pf1 IS NOW REBUILT FROM THE COMPLETE INDMONEY HISTORY (25-Sep-2026)** — every
  holding's trail = INDmoney's own trade rows since the position was last zero (real
  dates/prices, bonus credits as zero-cost lots), holdings row = FIFO-remaining
  qty/avg/oldest-lot date. Averages match INDmoney to the paisa; the only holding
  absent from the trade report is **Indo-MIM (IPO allotment — allotments never appear
  in a transaction report)**, left as-is. Backups in `outputs/`.
  **The bug this caught (Vishal: "current value and invested don't tally"):** five
  buys were DOUBLE-COUNTED (~₹1.06L) — he had bumped the QUANTITY on the dashboard
  for the 15/18-Sep trades before the `update_holding` guardrail existed (no
  transaction row), the 20-Sep rebuild therefore treated those shares as older
  "opening" lots, and the 25-Sep import from the broker report added the same buys
  again. **Lesson: "is this trade already entered?" must be answered from the
  HOLDING'S QUANTITY, not from the transactions table alone** — the trail can lag
  the holding. The guardrail now makes them inseparable, but any pre-guardrail
  quantity edit still leaves that trap.
  **INDmoney export gotchas:** (a) it mangles every 1st-of-month date to `Mon-YY`
  ("Sep-26" = 01-Sep-2026) — parse it as the 1st; (b) an "FY" export can silently
  omit months (the 25-Sep FY27 report began 06-Aug; an earlier export held
  02-Apr→04-Aug) — stitch exports and check the first row's date against the period
  in the header; (c) always import the EXACT execution price from the report, not
  a verbally quoted one (Minda: 679.1165 vs the 678.11 quoted).
  Replay tool: `scratchpad/replay_indmoney.py` (FIFO replay of all FY files +
  bonus events vs holdings) — worth promoting into the repo if this recurs.

## Known issues / backlog (as of 21-Jul-2026)
- **EBITDA IS NOW REAL (01-Sep-2026)** — was permanently blank because
  `fundamentals_daily` had no such column. `fundamentals.fetch_one` now delegates to
  `screener_data.snapshot` (one parser for that page, not two drifting ones) and stores
  **ROCE, ROE, Revenue/EBITDA TTM and OPM%**. `screener_data.ttm_metrics` prefers
  screener's own TTM column and falls back to summing trailing periods — using the
  ACTUAL reporting gap, so a half-yearly SME sums 2 periods, not 4 (verified: CWD).
  Needs a one-time migration:
  ```sql
  alter table fundamentals_daily
    add column if not exists roce numeric, add column if not exists roe numeric,
    add column if not exists revenue_ttm_cr numeric,
    add column if not exists ebitda_ttm_cr numeric,
    add column if not exists opm_ttm_pct numeric;
  ```
- **P/B was NULL for all 112 tickers** — `fundamentals.update_all` took the price from
  Yahoo `fast_info`, the exact call House Rule #1 says is blocked from datacenter IPs, so
  on Render it returned None and P/B was never stored. It now uses screener's own
  "Current Price" off the page already fetched; the Yahoo call is gone entirely. (The
  dashboard had been masking this by computing CMP/BookValue at render time.)
- EV/EBITDA still not shown: it needs enterprise value (debt + cash), a balance-sheet
  join we don't do. A blank beats a wrong multiple.
- Young listings show "INSUFFICIENT DATA" state until 45+ weeks of price
  history exist — self-heals, no action needed
- Render free-tier stability under real load — watch for exit-139 crashes;
  root-caused once already to Yahoo retry storms (fixed by excluding SME
  tickers from Yahoo calls and reducing quote-fetch threads 8→4)
  - **Worker OOM-restart FIXED without upsizing (05-Aug-2026, Vishal — "make it
    work with what we have", no upgrade):** the 512 MB Starter worker exceeded its
    memory limit and auto-restarted (Render email) during the results-season
    evening filing surge. Two drivers: (a) each filing PDF summary loads the PDF +
    base64 (~1.33x) AND `requests` copies the base64 again into the API body →
    ~50 MB transient per PDF, up to `MAX_SUMMARIES_PER_RUN`=10/cycle; (b) glibc
    malloc keeps freed heap in its arena, so over hours of the loop RSS creeps up
    (Python frees the objects but the pages never return to the OS). Fixes, all
    within 512 MB: `MAX_PDF_BYTES` 20→15 MB (still covers scanned results, caps the
    spike); `summarize_filing` now `del pdf_b64; gc.collect()` in a `finally` so
    summaries can't stack; and **`worker._reclaim_memory()` (gc.collect + glibc
    `malloc_trim(0)` via ctypes) after every NSE/BSE filings run**, which returns
    the freed pages to the kernel so RSS stays flat instead of climbing to OOM.
    `_NSE_RSS_CACHE` is also nulled after each run to release the ~2000-item feed.
    malloc_trim is a no-op off glibc (local Windows). The auto-restart self-heals
    and dedup means no double-alerts, so this was never data-loss — just downtime.
- Filing-summary classification: RESULTS filings now use a TYPED template
  (21-Jul-2026) — consolidated Revenue/EBITDA/PBT/PAT/EPS, each with QoQ + YoY %
  (plus an **EBITDA-margin line** — EBITDA/Revenue for all 3 periods — and a
  margin-bps-led "Take", Lakshmi 31-Jul-2026: rising margin + rising sales is his
  key combo; units cancel so it's unit-independent)
  (`alerts._summarize_results`/`_format_results`). Claude EXTRACTS raw line items
  from the PDF; Python computes EBITDA (=PBT+finance+depreciation), the %s, and
  unit→Cr — so no model-arithmetic error reaches a number (rule #2); unusable
  extraction falls back to the generic bullet gist. STILL generic for other
  types (order wins value/client/timeline, pledge/auditor 🚨 flags) — next.
  - **RESULTS column-mapping bug FIXED (31-Jul-2026, Lakshmi caught it on Clean
    Max):** the model mis-mapped columns on wide statements — pulling PBT/PAT/EPS
    from the PRECEDING-quarter column while revenue/finance/depn came from the
    current one (Clean Max Q1 showed PBT ₹75.3cr/PAT ₹45.4cr = LAST quarter's; real
    ₹94.0/₹55.2). Also flaky run-to-run. Rewrote `_summarize_results`: (a) model now
    transcribes the statement **COLUMN-BY-COLUMN** (`columns[]` each with period_end
    + is_quarter + ebitda_reported) so figures can't cross columns; (b) Python picks
    current/prev-Q/year-ago **by DATE + magnitude** — a period >3× the current
    quarter's revenue is a full-year/YTD column, NOT a quarter (Banswara lists 'year
    ended' as a middle column ~40× a quarter; is_quarter alone is unreliable because
    Q4 and FY both end 31-Mar); (c) **RE-ANCHOR + RECONCILE** PBT/PAT/EPS against a
    UNIVERSAL identity — every Ind-AS P&L has PBT = TotalIncome − TotalExpenses (or
    − finance − depreciation when shown separately, e.g. Clean Max). Per column, try
    both forms, match each column its best-fitting (pbt,pat,eps), keep the lower-
    residual identity → deterministically undoes any swap. If the CURRENT column
    still won't reconcile (>15% off), FALL BACK to the gist rather than emit a wrong
    number (rule #2). (The earlier EBITDA-line anchor was too rare — a 7-filing audit
    showed almost no statement prints an 'EBITDA' line; Total income/expenses are
    universal.) `_parse_stmt_date` handles 31-Mar-26 / 30.06.2026 / 'June 30, 2026'
    / ISO; results extraction max_tokens 900→2000 (the column JSON was truncating).
    Verified with the live API on Clean Max (swap), Banswara (Q4-vs-FY), and a
    7-filing audit (all reconciled or safely fell back). Test locally via
    `python dryrun.py filings-nse` with ANTHROPIC_API_KEY in secrets. KNOWN LIMIT:
    the reconciliation catches inter-column SWAPS, not a self-consistent wrong-SCALE
    mis-read (rare). Only the RESULTS table carries precise numbers — XBRL (acq/board
    changes) is structured tagged data and the generic gist is qualitative, so
    neither is subject to this table-column failure mode.
  - **RESULTS wrong-period bug FIXED (04-Aug-2026, Lakshmi caught it on Styrenix):**
    the current-quarter column is chosen by `max(period date)`, so a date-PARSE slip
    silently picks the wrong column. Styrenix printed its headers **'Jun, 30 2026'**
    (month-COMMA-day) and `_parse_stmt_date` read the DAY '30' as the YEAR → **2030**;
    'Mar, 31 2026' → 2031; so the March quarter out-sorted June and became 'current'.
    Result: the alert showed the PRECEDING quarter (₹826 Cr, −18% QoQ, everything
    collapsing) when the real Q1 was ₹1,010.9 Cr **+22% QoQ, PAT +88%, margin
    15.5→22.1%** — a scary-wrong flip (House Rule #2). Lakshmi read it as "standalone
    not consolidated"; it was actually consolidated data for the WRONG PERIOD (verified
    from the PDF: consolidated Jun rev ₹1010.9 Cr / standalone ₹768.0 Cr — our fixed
    output matches consolidated). Fix: `_parse_stmt_date` now has a **'MonName<sep>DD<sep>
    YYYY'** pattern (handles 'Jun, 30 2026' / 'June 30, 2026' / 'Mar 31, 2026') placed
    BEFORE the day-optional pattern that mis-fired. Verified live on the Styrenix PDF
    (now reads Jun-2026 consolidated) and against all prior date formats. **Lesson: the
    period selection is only as good as the date parse — any new header format is a
    silent wrong-column risk.**
  - **RESULTS exceptional-item distortion FIXED (06-Aug-2026, Lakshmi caught it on
    Advent Hotels):** EBITDA was `reported PBT + finance + depreciation`, so a large
    EXCEPTIONAL one-off sitting in reported PBT flowed straight into EBITDA. Advent's
    **year-ago quarter had a ₹41.6 Cr exceptional GAIN**, which faked an **84.7%
    year-ago EBITDA margin** and a "-58% EBITDA / margin pressure" Take — when the real
    OPERATING quarter was **UP ~8%, margin 32.8→35.5%** (operating PBT more than
    doubled). Fix: extract the **signed `exceptional_items`** line per column (+gain /
    −charge) and compute **EBITDA = PBT + finance + depreciation − exceptional**, so
    one-offs are stripped; a **⚠️ line flags any period with a material exceptional**
    (>3% of revenue) since the reported PBT/PAT/EPS YoY/QoQ are still distorted by it.
    **Format-agnostic (the key subtlety):** do NOT compute EBITDA as `TotalIncome −
    TotalExpenses + finance + depn` — whether TE *includes* finance/depn varies by
    company (Advent's TE includes them → TI−TE = pre-exceptional PBT; Styrenix's TE
    EXCLUDES them → TI−TE already = EBITDA), so that form double-counts and false-flags.
    `PBT + fin + depn − exceptional` is correct for both. `exceptional_items` rides the
    re-anchor pool (travels with its PBT if columns are reassigned) and defaults to 0,
    so the no-one-off majority is unchanged. Verified live: Advent (real operating story
    + flag) and Styrenix (unchanged ₹223.6 Cr / 22.1%, no false flag).
  - **RESULTS "margin pressure" mislabel FIXED (11-Aug-2026, Lakshmi caught it on
    Krishival):** the Take called a quarter with **revenue +80% YoY and EBITDA +50% YoY**
    "margin pressure", purely because the margin RATIO slipped 15.6→13.0% — while EBITDA
    in rupees grew ₹7.7cr→₹11.6cr and the SEQUENTIAL margin actually EXPANDED. Every
    number was arithmetically correct; the **verdict** was the opposite of the story.
    Lesson: a falling margin % is not automatically pressure — scaling hard almost always
    dilutes the ratio. Fix: the Take now weighs **EBITDA growth in RUPEES** (`eb_yoy`), so
    rev-up + margin-down + EBITDA-up reads *"growing, margin diluted"*, and only
    rev-up + EBITDA **flat/falling** is called *margin pressure*; when the QoQ margin
    disagrees with the YoY read it is appended ("but QoQ margin UP x→y%") since the
    sequential number is the fresher one.
    **Same alert also exposed run-to-run column flakiness:** the live run dropped the
    PRECEDING-QUARTER column entirely, so every QoQ read "—" (a re-run minutes later
    had it). `_RESULTS_JSON_PROMPT` now states that an Indian quarterly statement almost
    always prints FOUR columns, that two columns often share an end date (Q4 and FY both
    end 31-03) and BOTH must be returned, and that omitting the preceding quarter
    silently loses every QoQ. Side benefit: Advent now extracts its preceding quarter too
    and flags a ₹15.7cr exceptional there that was previously invisible.
    **ROOT CAUSE OF THE FLAKINESS FOUND AND FIXED — `temperature: 0`.**
    `_anthropic_pdf_call` set no temperature, so the API defaulted to **1.0 (maximum
    sampling randomness)** on what is a pure TRANSCRIPTION task. That is why the same PDF
    yielded different comparison-column figures on consecutive runs and why a column was
    sometimes dropped. Reading numbers off a table has exactly one right answer — there is
    nothing to sample. With `temperature: 0` the extraction is **deterministic**: verified
    by running Krishival 3x (byte-identical, same SHA) and Advent + Styrenix 2x each
    (identical). This applies to EVERY filing summary — results, XBRL and the generic
    gist — so the whole summary pipeline is now reproducible. Any future
    "the alert said something different last time" is a real bug, not sampling noise.
    (Opus 5 REJECTS `temperature` with a 400, so it now rides the Haiku call only.)
  - **RESULTS MOVED TO OPUS 5 + model-independent checks (29-Oct-2026, Lakshmi:
    Shadowfax numbers wrong, Menon Bearings unsummarised).** Haiku misread both on one
    day:
    - **Shadowfax:** it took the H1-FY26 column (₹1,806 Cr) as the Sep-25 quarter (₹982 Cr), so "revenue −15% YoY" went out when the truth was +57%.
    - **Menon:** it read the lakh-grouped "98,33.06" as 98.33, so revenue showed as ₹1.0 Cr, 100× too small.

    (Shadowfax PBT = PAT is REAL: there was zero tax. The template now says so.)

    **EBITDA NOW EXCLUDES OTHER INCOME (Lakshmi 29-Oct-2026):** EBITDA = PBT + finance + depreciation − exceptional − other income. On Indegene, other income halved (₹29 → ₹15 Cr), so the old formula read EBITDA −1.2% QoQ while the company reported +4.3%.
    Now: ₹185.7 Cr, +32.1% YoY, vs the company's ₹187.3 Cr, +32.0%.
    The prompt extracts `other_income` per column (0 when no such line); unknown other income BLANKS that period's EBITDA rather than leaving it in.
    PBT/PAT/EPS stay exactly as reported. Shadowfax's 6.7% vs its own "Adj. EBITDA 5.0%" is the company's own adjustment, not ours.

    Sonnet 5 and Opus 5 both read every figure right.
    **Cost: only the statement pages go to Opus** (`_results_pdf_b64`, Vishal: "₹19 per news is high, sub-₹10"). The whole 13-page PDF was ~35k tokens, ~$0.21 = ₹19. Tier 1: pypdf's text layer finds the consolidated P&L page (+ the next page if it has no "per share", i.e. EPS spilled over). Tier 2, for scanned PDFs: Haiku names the pages (~₹3). Only if both fail does Opus read the whole PDF. Output is asked as one-line JSON.
    Measured 29-Oct-2026, same figures as the full-PDF read: Shadowfax **₹4.7**, Menon **₹6.0** (2 pages), Aeroflex scanned **₹8.2** (Haiku locator ₹3.2 + Opus ₹5). `pypdf` is now in requirements.txt.

    **Checks that run on any model** (`_period_checks` + TTM yardstick). Each one REJECTS the typed template and falls back to the gist:
    (a) the model returns `months` per column from the HEADER, which decides quarter vs YTD;
    (b) the preceding quarter must end exactly 3 months earlier;
    (c) quarter + preceding quarter must equal the printed half-year, within 3%;
    (d) a current YTD column requires a prior-year YTD column, and the year-ago quarter must be under 95% of it;
    (e) quarter revenue must be 0.2–5× our own `fundamentals_daily.revenue_ttm_cr`/4.

    Replayed Haiku's two bad extractions: both rejected.

    **RE-ANCHOR REMOVED: VERIFY, NEVER MOVE (Strides 29-Oct-2026).** Lakshmi's 18:46 Strides alert printed PBT/PAT/EPS with QoQ and YoY SWAPPED. The model had read EVERY column correctly (replayed: even Haiku). Our own July "re-anchor" step MOVED the profit rows between columns: it compared raw PBT with TotalIncome − TotalExpenses (pre-exceptional), and June's ₹63 Cr one-off gain made June look like Sep-2025.
    The step is gone. Python never moves a number the model read. Each shown quarter's PBT (net of its own exceptional) must match its own income − expenses within 10%; otherwise the typed template is BLOCKED and the gist is sent. A deliberately swapped Strides is now blocked.
    **Lesson: a "correction" step that rearranges model output is itself a source of wrong numbers. Checks may reject, never rewrite.**
    **93-FILING AUDIT (29/30-Oct-2026, Vishal: "run the last 100, self-validate").**
    Every NSE results PDF since 1-Jul for all tracked India names was read three ways:
    - NEW = production;
    - OLD = the code before 29-Oct 20:12;
    - REF = Sonnet 5 on the full PDF with a separate plain prompt.

    Every NEW-vs-REF disagreement was settled against the printed page (text layer, or the scanned image read by eye).
    - **Result: NEW was right in every dispute**, including Bliss, PGIL and Optiemus digits; JTL, Indo-MIM and OneSource period order; Shivalik and Mukka revenue line; UFLEX and Krishna final PAT. The one exception is a smudged EPS digit on Shringar. REF itself slipped ~10 times.
    - **OLD had wrong numbers in 36 alerts, 25 of them major** (quarters swapped, 10–100× magnitude, wrong year-ago column).
    - **Cost:** ~$58 total for the audit. Production averages ₹5.8 per results filing.

    Fixes from the audit:
    (1) The reconcile allows the **share of JV/associate profit** (`share_of_jv`) and the statement's own printed chain via `profit_before_exceptional`. These had falsely blocked Welspun, Engineers India, Astra, Texmaco, Mukka, Optiemus and Black Box: blocks went 13 → 3, and the 3 left are letters or non-statements.
    (2) One-off lines such as "profit on sale of shares of associate" count as exceptional (Welspun).
    (3) **pat = TOTAL profit after the associate/JV share**, never "attributable to owners". Opus has no temperature control and had flipped between the two (UFLEX).
    (4) When the trimmed pages hold no statement, it retries once on the full PDF (SSWL).
    (5) Opus max_tokens is 16000 (8000 truncated Bliss's 12-column rotated scan).
    (6) The Haiku page locator gets 300 tokens (60 truncated it).

    **SECOND READER before every results alert (`_verify_results`, Vishal 30-Oct-2026: "₹2-3 a filing to validate is good").**
    The arithmetic checks can't catch a misread that still adds up (one revenue digit, gross vs net revenue), so:
    - **How it works:** `VERIFY_MODEL` (Sonnet 5) reads the SAME pages with a plain prompt (`_VERIFY_PROMPT`, which pins each line's definition). Every figure we show must match it exactly. On a disagreement, a SECOND Sonnet read decides: a figure stands only if that read confirms our value. Never Opus checking Opus.
    - **Disputed figures are blanked**, along with anything derived from them (EBITDA from PBT, margin, %s), plus a ⚠️ "not shown — two reads disagree" line. The whole table is withheld (`_withheld_body`) only when this quarter's revenue, PBT and PAT are all disputed.
    - **No verifier answer** returns None, so the alert goes out as "Summary pending" and is retried.
    - **Measured on the 88 verified filings:** Sonnet agreed on 80 at ₹1.70 a filing. Every disagreement was its own slip, cleared by the second read. Haiku disagreed on 31/88 and was rejected as the checker.
    - **End-to-end cost:** about ₹7 per results filing (Opus ~₹5 + Sonnet ~₹1.7).
    - **Planted test:** Strides revenue 14,297.34 → 14,927.34 passes every arithmetic check (half-year only 2.3% off) and is CAUGHT; the revenue line is dropped.
    - Vishal declined the weekly self-audit and a permanent test set (cost).
    **Before changing the results prompt or checks again, re-run this audit.** A prompt tweak can shift other filings; every change above was validated on all 93 before pushing.
    **Prompt:** with two "profit before tax" lines, use the LAST one (after the JV/associate share).
    **Page trimmer:** prefers pages printing the revenue line (whitespace-insensitive, since OCR printed "ope rations"); it skips notes pages that only mention PBT, and adds the next page for EPS per statement page.
    Verified on Strides, Shadowfax, Menon, Indegene (every figure matches each company's own release) and Aeroflex (scanned).
    **Retry:** a PDF whose summary failed for a RETRYABLE reason sends the headline with "Summary pending" and records `pdfowed`. Later polls retry it (max 3 per process) and send a 🔁 follow-up (`pdfsummary`). Retryable means: download failed, API error or timeout, or the per-run cap was hit. A model answer that failed the checks is NOT retried, since paying again buys the same answer.
    **Duplicate fix:** the lenient RSS parser now XML-unescapes exactly like the strict one. Before, `&amp;#8377;` vs `&#8377;` made two fingerprints, so Shadowfax's press release alerted twice. Verified: all 1,880 feed items are now identical under both parsers.
- **Filing-match bug FIXED (21-Jul-2026):** NSE filings for many holdings were
  silently never alerting. The NSE RSS `title` is the COMPANY NAME, not the
  symbol, but the code matched `^SYMBOL` against the title → 0 hits for any stock
  whose symbol ≠ first word of its name (e.g. South West Pinnacle / SOUTHWEST).
  Confirmed against the live feed. Fix: match the symbol parsed from the
  attachment link (`/corporate/SYMBOL_…pdf`), case-insensitive, company-name
  fallback. Also fixed: pubDate was parsed with the wrong format so every NSE
  filing had a BLANK date; and the RSS fetch now retries + tolerates a truncated
  feed (lenient per-`<item>` regex) instead of losing the whole run.
  - **Matching is EXACT, never substring** (portfolio-wide audit 21-Jul-2026):
    match on exact link-symbol OR exact normalised company name. A substring
    attempt false-fired badly ('EMS' inside 'R Systems'/'ZF…Systems' → other
    companies' filings mis-attributed). NSE's filing-link token is often NOT the
    trading symbol (NEWGEN→NEWGEN2, CENTENKA→CENTURYENKA, NORTHARC→NACL2020,
    VIYASH→SEQUENT1), so the exact company NAME is the reliable anchor.
  - **Name match now uses NSE's OFFICIAL company name (29-Oct-2026, Lakshmi's AGI Greenpac
    results never alerted).** AGI matched on NEITHER signal:
    - it was stored as "AGI Green**pack**" (NSE: "AGI Greenpac");
    - its filing links carry its old name **HSIL**.

    So all 18 filings since 1 Sep went nowhere, with no log line. `alerts.nse_official_names()` reads NSE's
    `EQUITY_L.csv` + `SME_EQUITY_L.csv` (archives host, refreshed daily) and the matcher accepts
    the feed title against EITHER our stored name or NSE's own. `_norm_name` reads "&" as "and".
    **Link tokens are unreliable as a primary key:** an audit of all 64 NSE names found many filings uploaded under NSE staff ids (`TEAM_SANDESHC`, `TEAM_BBODADE`). It also found AEROFLEXINDIA, EMILTD, NETWEB1234, TIPSINDLTD, RENTMOJO, and a phone number for Shadowfax. Engineers India, Great Eastern and Sunflag were typed differently from NSE, so they matched only when the token happened to be the symbol, and partly missed.
    A tracked symbol absent from NSE's master now prints a ⚠️ (fail-visible). Audit script pattern: NSE `api/corporate-announcements?symbol=` (home IP only) for each name's real tokens + `sm_name`.
  - **Filter is a BLACKLIST, not a whitelist (23-Jul-2026).** We used to alert
    only on `MATERIAL_KEYWORDS`; a whitelist can only catch what we thought of in
    advance, and it silently dropped Solara's **press release** and its **"Change
    in Directors/KMP/Auditor"** filing (Lakshmi spotted the miss). Now we alert on
    EVERYTHING except `ROUTINE_KEYWORDS` housekeeping (trading window, newspaper
    publication, monitoring agency, statement of deviation, ESOP "pursuant to
    exercise", …). `MATERIAL_KEYWORDS` survives only to ⭐-flag the high-signal
    ones. Measured effect on a normal day: 5 → 11 alerts across ~50 holdings.
    **Do not revert to a whitelist** — missing a filing is the cardinal sin here.
  - **`python alerts.py filings-audit`** (new): read-only, no Telegram — lists,
    for every NSE holding+watchlist name, which of today's filings the engine
    matches and how it treats each (⛔ SUPPRESSED / ⭐ starred / • alerts). Kept
    in lock-step with run_filings (both scope holdings+watchlist, both label via
    ROUTINE_KEYWORDS). Run it anytime to spot-check coverage — the scalable check.
  - **Hardening (23-Jul-2026, second review pass):** (a) all HTML-interpolated
    fields are `html.escape`d incl. the results-template `company`/`period` and
    the generic gist — an unescaped `&` (e.g. Sathlokhar "E&C") would 400 the
    whole Telegram chunk, and with write-after-send that filing would retry
    forever + burn summary calls. (b) `no_audience` fingerprints (Vishal-only
    stocks) are NOT marked seen, so if Lakshmi buys one while the filing is still
    live it still alerts. (c) `_fetch_all_rows` paginates the FULL-read tables
    (transactions→XIRR, realised→FY P&L) past the 1000-row cap — truncating
    those would be a House-#1→#2 wrong-number bug (not biting yet: ~90–135
    rows/pf). `filings_seen` dedup still uses newest-1000 via `_load_seen`.
    KNOWN LEFT: `trade_journal` read uses `.in_()` (31 rows, low stakes) — not
    paginated yet.
  - **Filings cadence (split by exchange):** NSE announcements run **every 15
    min** (`filings-nse`, `run_filings(nse_only=True)`, 08:30–23:15 IST) — the
    archives host is friendly, safe to poll often. BSE rides the **hourly full
    run** (`filings`, worker `BSE_FILINGS_INTERVAL=3600`). Was twice-daily; results/
    board outcomes drop in the EVENING and the NSE feed is only a ~1-day snapshot,
    so infrequent polling let them age off unseen. `MATERIAL_KEYWORDS` now
    includes "board meeting" (results are decided there).
  - **BSE filings had NEVER worked → fixed via Screener (04-Aug-2026, Vishal
    caught it):** `fetch_bse_announcements` hit BSE's `AnnGetData` API, which BSE
    rebuilt behind an **Akamai JS challenge**: it returns HTTP 200 + `"No Record
    Found!"` to any plain HTTP client — proven exhaustively (plain requests, TLS
    impersonation via `curl_cffi`, and a REAL headless Chrome all failed; the live
    ann page makes 0 XHR calls = server-rendered). Net effect: **0 BSE filings had
    ever reached `filings_seen`** (checked: 0 of 291 rows). NOTE BSE's *other* API
    endpoints (deals `fetch_bse_deals`, quote `ComHeader`) DO answer plain
    requests — only announcements is JS-walled. Fix: **scrape Screener.in**
    (`fetch_bse_announcements_screener`) — it aggregates BSE announcements, is
    reachable from a datacenter IP (our fundamentals scraper already proves it),
    and ingests a filing within **minutes** (measured a live filing at '4m' on
    Screener), so the hourly poll gives ~1h latency. Returns the SAME
    `{headline,date,url}` shape → drops into run_filings unchanged (dedup / routine
    filter / AI PDF summary / Telegram). **Parser gotchas (both fixed):** (a) SCOPE
    to the `<div class="documents flex-column"><h3>Announcements</h3>` block — the
    page's "Annual reports"/"Concalls" sections have identical `<li>` shape and
    leaked dateless "Financial Year 20XX" items (no date → past the cutoff) whose
    huge PDFs also blew the summary token limit; (b) the per-item timestamp is a
    `<span|div class="ink-600 smaller">` holding either "36m" or "DD Mon - <desc>"
    — parse the leading token, drop the desc. `_screener_reltime_to_iso` maps
    'Nm'/'Nh'→today, 'Nd'→today−N, 'DD Mon[ YYYY]'→that date (all resolve to the
    real filing DAY, so a later poll's shifted label still fingerprints the same →
    no duplicate). Politeness: 1.5s/name, back off on 429/403. **Dual-listed BSE
    names route to NSE instead** (`BSE_TO_NSE`, near-real-time via the working RSS):
    Kwality=KPL, Time Technoplast=TIMETECHNO (verified on NSE's master equity list;
    the other 7 — CWD, Hemant Surgical, True Colors, Shree Ganesh, Lehar, BMW
    Industries, TANFAC — are BSE-only, so Screener is their only source). The old
    `fetch_bse_announcements` is kept but SUPERSEDED/uncalled.
  - **Summaries were silently DEAD + XBRL link fix (31-Jul-2026, Lakshmi caught
    both):** ROOT bug — `_download_pdf_b64` referenced an **undefined `HEADERS`**,
    so it NameError'd inside its bare `except` and returned None for EVERY PDF →
    `summarize_filing` bailed before calling Claude → every filing had gone out
    **headline-only since that code landed**, regardless of the (present)
    ANTHROPIC_API_KEY. Fix: module-level `HEADERS` (browser UA) + logging on the
    missing-key / fetch-fail paths (were silent, rule #3). Content upgrades:
    generic gist now ends with a "Why it matters" line; the results template ends
    with a computed **"Take:"** line (margin story from the numbers, Python-derived
    — rule #2). `dryrun.py` now passes ANTHROPIC_API_KEY through so
    `python dryrun.py filings-nse` previews real summaries.
  - **XBRL intimations (`_filing_link`):** NSE board-meeting **prior intimations**
    are `/corporate/xbrl/…WebXMLFile_….xml` links that **404** and can't be
    summarized. So: the AI gist ONLY runs on `.pdf` attachments; non-PDF NSE
    filings stay headline-only (the full headline IS the payload) and their link
    is swapped for the stock's **NSE page** so it's never dead. Headline cap raised
    200→500 (was double-truncated, cutting "June"→"Ju").
  - **Structured XBRL now summarized (31-Jul-2026, `_summarize_xbrl`):** many
    material NSE filings are XBRL-only with a vague generic headline (e.g. "Change
    in Directors/KMP/SMP/Auditor/RTA"). Some XBRL WebXMLFiles ARE publicly fetchable
    (Change-in-Management `CIMG_*` returns 200; others like `Reg30` restructuring
    404). For fetchable ones we now PARSE the fields — **free, no LLM/token** — into
    who / appointment-vs-exit / effective date, e.g. "Appointment · KMP: Ms. Monika
    Bohara — Company Secretary (eff 03-Aug-2026), routine appointment(s)". A 🚨 flag
    fires when an **auditor or director is resigning/removed** (classic smallcap red
    flag). Wired into run_filings as the non-PDF branch (`.xml` → `_summarize_xbrl`);
    404/unknown types still fall back to headline + NSE-page link. Extend by adding
    a parser for another XBRL schema keyed off its tag set.
    - **Reg-30 acquisitions now parsed too (`_summarize_xbrl_reg30`):** target /
      consideration (₹ cr) / rationale / target financials / timeline, with a 🚨
      RELATED-PARTY flag. **KEY finding — the XBRL 404 is a PUBLISH DELAY, not a dead
      link:** NSE posts the WebXMLFile minutes-to-hours AFTER the RSS headline, so a
      3-min poll often 404s but the file appears later (verified: Banswara's Reg30 was
      404 fresh, 200 next day). CIMG tends to publish fast, Reg30 slow. The NSE
      announcements API DOES expose companion PDFs but is datacenter-IP-blocked
      (House Rule #1), so unusable from the worker.
    - **SOLVED via alert-now-then-follow-up (Lakshmi chose this 31-Jul-2026):** the
      headline goes out immediately (never delayed/missed); each later poll re-tries
      `_summarize_xbrl(url)` and, once NSE publishes the file, sends a ONE-TIME
      follow-up: **🔁 "<company> — filing update"** + an **"↳ earlier: <headline>"**
      echo so it's unmistakably linked to the original headline alert, then the
      parsed summary. Dedup uses a SECOND fingerprint
      `_fingerprint(sym, headline, date, "xbrlsummary")` so there's **no schema
      change** and no duplicate: first-sighting-with-summary records BOTH fps (no
      follow-up); headline-only records just `fp`, leaving `fp_sum` open for the
      follow-up. `alerts_by_group` items are now `(fps_list, body)`. Verified live in
      dry-run on a Jitf "Change in Directors" filing (4 director appointments).
      - **BACKLOG (deferred 31-Jul-2026, only if Lakshmi wants the visual):** native
        Telegram threaded reply (`reply_to_message_id`) instead of the 🔁+echo text
        link. Decided AGAINST for now — it's MORE work not less (needs `send_telegram`
        to return the message_id + a schema column to persist it across polls), and it
        clashes with our BATCHED sends (a msg id points at a chunk of many filings, so
        the reply wouldn't target the specific headline unless we un-batch → more
        messages). No cost/bandwidth upside (Telegram is free; same # messages; summary
        cost identical). The 🔁 + "↳ earlier:" echo gives the linkage with none of that.
- Bulk/block deals: BUILT for NSE + BSE (21-Jul-2026) — `alerts.run_deals`.
  NSE: `fetch_nse_deals` reads daily bulk.csv/block.csv (friendly archives host),
  matched by trading SYMBOL. BSE: `fetch_bse_deals` hits BulkDeal_Beta/BlockDeal_Beta
  (routes found by inspecting bseindia.com's JS bundle — the naive BulkDeals/w
  guesses were invalid routes; verified vs live 200/JSON), matched by SCRIP_CODE
  so BSE-only SME names (CWD/HSIL/etc.) are covered. Evening `deals` job, 21:15
  IST (EOD data). Dedup reuses filings_seen. Insider/promoter + pledge come via
  the filings feed keywords (insider/encumbr/acquisition of shares/disposal of
  shares) — the dedicated NSE PIT API returns empty/blocked.
  STILL TODO: a richer typed insider format (who/how many shares).
- Resend email digest DELIVERS to Vishal's address (confirmed 01-Aug-2026 — he
  gets it); domain verification may still be pending for a branded from-address,
  but it is NOT blocking delivery. **The Friday digest is now TWO SEPARATE EMAILS
  (Vishal 07-Aug-2026): his own book in one, the Lakshmi+Abinaya book in another**
  — `run_digest` filters holdings by group and calls `_digest_for` twice (each
  self-contained: its own header count, EXIT box, and all-holdings states table),
  so neither email carries the other's long states list (Vishal's complaint: the
  combined email got too long). `_digest_for(..., label=, telegram=)` — `label`
  names the email (subject + header), `telegram=False` suppresses the teaser for
  the email-only Vishal digest. The Telegram TEASER rides ONLY the Lakshmi/Abinaya
  email (Vishal opted out). Each call stores its portfolios' `digest_history`
  snapshots, so pf1's week-over-week / vs-index scorecard builds from the next
  Friday on. NOTE: email creds (`RESEND_API_KEY`/`DIGEST_EMAILS`) live on
  GitHub/Render, NOT in local secrets — a real send only happens from the Friday
  cron or the `send_digest_now` dispatch, not from a local run.
- **Digest-vs-dashboard VALUATION CROSS-CHECK (08-Aug-2026, Vishal — after two
  wrong-money bugs in one day).** The digest prices holdings via
  `signals.current_state(...)["close"]` (weekly bars) while the dashboard uses
  `app.fetch_live_prices` (live quote / daily bar / bhavcopy). Two code paths, one
  question — and they drifted twice: (a) the weekly-close reconcile knocked ~10%
  off **PGIL** (₹2,221 vs the true ₹2,464), and (b) **young listings** (<45wk, state
  INSUFFICIENT DATA) returned NO close, so the digest fell back to **PURCHASE COST**
  — hiding a 25% loss on Advent Hotels (cost ₹197 vs market ₹148) and understating
  young winners. Both looked plausible and tripped nothing; only Vishal reading the
  PDF against the dashboard caught them. **Root lesson: valuing at cost is the most
  dangerous kind of wrong — it reads as "no gain/loss" exactly where the truth
  matters, and a blank would have raised questions on day one (rule #2).**
  Guard: `_valuation_mismatches` re-prices EVERY holding through an independent
  daily path (`_independent_price` → `signals._fetch_daily`, never the weekly bars)
  and flags two kinds — **COST** (digest has no price → cost fallback) and **DRIFT**
  (both priced, >`RECONCILE_PRICE_TOL_PCT` 2% apart) — plus a portfolio-total gap
  (`RECONCILE_VALUE_TOL_PCT` 0.5%) so many small gaps can't slip under the per-
  holding bar. It runs in `_digest_for` **BEFORE the per-portfolio loop**, because
  that loop WRITES the `digest_history` snapshot — blocking there means nothing wrong
  is emailed *or* stored (a bad snapshot would poison next week's WoW too).
  `DIGEST_RECONCILE_MODE`: **block** (default — refuse to send, log why),
  `warn` (send with a red ⚠️ MISMATCH banner listing the offending holdings), `off`.
  Both historical bugs were replayed against it and are CAUGHT with the stock named.
  **REFERENCE IS NOW NSE'S OWN BHAVCOPY FILE (22-Aug-2026), not the Yahoo daily path.**
  The guard BLOCKED both digests over a 15% gap on Welspun — and the digest was RIGHT:
  NSE's file said Rs 2,311.90, exactly what the digest used, while the independent
  Yahoo *daily* series was missing Friday entirely (it ended Thursday) even though the
  *weekly* series had it. Same "Yahoo drops the latest session" gremlin as the false
  HFCL EXIT and the wrong Today's P&L, landing on a third consumer. `_independent_price`
  now resolves NSE names from `_bhav_reference()` — ONE bhavcopy download per run covers
  every symbol (~3.5k), it is the exchange's published file rather than a redistribution
  (House Rules #1 + #5), and it costs one request instead of N quote calls. Falls back to
  the daily path for SME/BSE names and if the file is unavailable. After the change the
  same run reconciles to **Rs 0 gap for Vishal and Abinaya, Rs 8,793 (0.03%) for Lakshmi**
  (the residual is BSE/SME names not in the NSE file). **Lesson: a guard whose own
  reference can go stale will eventually block the real thing — and a digest silently not
  sent is worse than the mismatch it was protecting against.**
  Spot-check anytime, read-only: **`python alerts.py reconcile`** (or
  `python dryrun.py reconcile`) — prints per-portfolio digest-vs-independent totals.
  Both paths settle to the same Friday close on healthy data and the digest only runs
  after the close, so a real gap means one side is stale — don't "fix" it by widening
  the tolerance.
- **52-week-high bug FIXED (27-Jul-2026, Lakshmi caught it):** the watchlist/holdings
  "52W High" (and "% vs 52WH") read badly low — up to ~20% — because
  `signals._fetch_daily`'s Yahoo branch fetched only `period="6mo"`, so
  `high_52w = close.tail(252).max()` silently took a **6-MONTH CLOSE** high (`.tail(252)`
  on ~126 bars returns everything). Fixed: fetch **2y**, carry the intraday **`high`**
  column, and compute `high_52w` as the max intraday high over a **rolling 365-CALENDAR-day**
  window (matches Kite/screener). **Split safety VERIFIED** on Websol's 10:1 split — Yahoo's
  `auto_adjust=False` OHLC are already split-adjusted (only dividends aren't), so no raw
  pre-split price leaks in; House-Rule-#10 is a bhavcopy-only concern and that path is
  adjusted-on-read. **GUARD (rule #7):** returns `None` → cell shows "—" when <~1yr of
  history (young listing / partial bhavcopy backfill, since `MIN_BHAV_DAILY_ROWS=60` can win
  the source), so the 52W window can't silently differ per row. `high_52w` is **display-only**
  — no alert path consumes it. The sibling `peak` (risk-stop, 126d) is deliberately 6-month
  and was NOT touched.
- **Today's P&L intraday bug FIXED (31-Jul-2026, Vishal caught it):** during market
  hours `app.fetch_live_prices` took the "bar (settled close)" branch because Yahoo's
  DAILY endpoint returns today's IN-PROGRESS bar (its date >= expected close) and that
  daily series frequently OMITS the prior session — so `b_prev` (`iloc[-2]`) was TWO
  sessions stale and **every holding's day-change was computed against a 2-day-old
  close**. Dashboard showed Today's P&L **-Rs 13,282** on a day the broker showed
  **~+Rs 20k**; e.g. ADF Foods rendered -8.4% (276 vs a stale 301.8 from two days back)
  when it was really +5.4% (276 vs the true prior close 262.1). Fix: the settled-bar
  branch now also requires **`not market_is_open()`** — intraday the live **quote**
  wins (its `previous_close` is the correct reference). After the fix Today's P&L read
  +Rs 29,929, matching the broker. **Display-only** (KPI + Day Change % column); no
  alert path consumes it. **Caveat (unchanged):** SME/bhavcopy names have no live feed,
  so intraday their "day change" is still the last EOD session's move — structural.
- **False state-change alert FIXED (03-Aug-2026, Lakshmi caught it):** the SAME Yahoo
  "drops the latest session" gremlin as the Today's-P&L bug, now on the WEEKLY flowchart.
  Yahoo's 1-wk bar silently omitted Friday's session, so HFCL's just-completed weekly
  close came back as **Thursday's ₹184.69 (below the 10wEMA) instead of Friday's true
  ₹193.92 (above it)** → fired a false **🟣 MOMENTUM FADING** when the real state was
  **MAINTAIN/ADD** (stock was actually +4% making new highs). The stale numbers
  reproduced the alert EXACTLY (184.69 / 10wEMA 188.9 / 20wEMA 162.4). Fix:
  `signals._reconcile_last_week` — `current_state` (the single chokepoint BOTH the
  dashboard and `alerts.run_states` use) now cross-checks the last weekly close against
  a FRESH `_fetch_daily` for the **same ISO week** and corrects it if they disagree.
  Only trusts the daily side when it's **at least as fresh as the weekly frame**
  (`dd.index.max() >= wk_ts`), so it can NEVER move the close in the staler direction;
  the bar's high/low are widened to stay internally consistent; correction fires only on
  a >0.5% gap and logs WHY (rule #3). SME names resolve both sides from the same bhavcopy
  table → agree → untouched. Verified: stale frame corrects 184.69→193.92 /
  FADING→MAINTAIN/ADD, healthy frame left unchanged, live `states` dry-run reads
  MAINTAIN/ADD. **Third lesson that a wrong number is worse than a blank (rule #2)** —
  and the second consumer of Yahoo dailies to need its own freshness guard (the guard
  doesn't port automatically — you must add it at each new consumer, cf. the `_sane_quotes`
  lesson). Self-heals: next states run sends "HFCL → MAINTAIN/ADD (was MOMENTUM FADING)".

## Stage-2 thesis scorecard (`thesis.py`, Lakshmi 16-Aug-2026)
**The problem in his words:** he *"is not able to spend time to get context on all these
different companies — that's the reason he is not able to maximise success rate"* picking
stage-2 names. So when a stock goes on the watchlist, this builds the context for him.

**7 pillars, 0-2 each, /14** — RQ Results Quality · DU Durability · MG Margin Direction ·
VA Valuation · SM Smart Money · GV Governance · TE Technical.
Tiers: **12-14 STRONG SETUP / 9-11 BUILD SLOWLY / 6-8 WATCHLIST / 0-5 AVOID.**
**HARD RULE: GV=0 caps the verdict at WATCHLIST** no matter the total (verified in test:
12/14 with GV=0 → WATCHLIST). The cap only ever LOWERS a verdict.

**THE DESIGN DECISION — the model does not touch the numbers.** The workshop prompt this
came from has Claude research everything, including financials. We invert that:
| Pillar | Source |
|---|---|
| RQ, MG, VA | `screener_data.py` — parsed quarterly table, OPM bps deltas, P/E, P/B, ROCE, ROE, CAGR |
| TE | `signals.py` — **scored in Python** (`thesis.score_technical`), never asked of the model |
| DU, SM, GV | Claude Opus 5 + `web_search_20260209`, must cite a primary source |
Python also owns the pillar total, the tier lookup and the GV cap. **Rationale: every
wrong-number bug this project has shipped came from a model transcribing or doing
arithmetic it should have been handed** (Clean Max columns, Styrenix date, Advent
exceptional item, Krishival's "margin pressure" verdict). Here the model does judgment
only. Because TE comes from the same `signals` functions the alerts use, **a thesis and a
5/21-DMA alert can never disagree about the same stock.**

**FAIL-SAFE:** with no parseable quarterly financials it returns `INSUFFICIENT_DATA` and
publishes NOTHING. Scoring RQ/MG/VA as 0 would read as "bad company" and drag a good one
to AVOID — a blank beats a wrong number (House Rule #2).

**API specifics (verified live 16-Aug-2026 — do not "fix" these from memory):**
- Model `claude-opus-5`. **`temperature` is REJECTED with a 400 on Opus 5** — so this
  cannot reuse `alerts._anthropic_pdf_call` (which correctly pins `temperature: 0` for
  the Haiku *transcription* work). Different job, different call.
- Web search tool type is **`web_search_20260209`** (not the `_20250305` variant).
- Structured JSON via `output_config={"format": {"type":"json_schema","schema":…}}`;
  effort rides the same object. Schema needs `additionalProperties: false` everywhere.
- Uses the official `anthropic` SDK (added to requirements.txt), **streamed** — Opus 5
  thinks by default and these calls are slow enough to trip a plain HTTP timeout.
- **`pause_turn` must be resumed** (`thesis._final_message`): server-side web search runs
  its own loop and stops mid-turn at the iteration cap. Not resuming returns a partial
  answer that looks complete (House Rule #7).
- **Research is cached to `.cache/thesis/<ticker>_<date>.research.txt` (gitignored).**
  Learned the hard way on the first live run: research finished (17 tool calls, 18k chars)
  and was thrown away when the next call failed, so a re-run paid for all of it again.
- **COST — measured, not estimated (Vishal caught this 16-Aug-2026).** The first
  live run cost **~$1.00 for ONE stock**, against an estimate of $0.35-0.50. The miss
  was the INPUT side: every web-search round re-sends all results gathered so far, so
  17 rounds compound input tokens far faster than the visible answer grows (~120k input
  tokens). Fixed by (a) tuning defaults DOWN — research runs at **effort `medium`**
  (it's search-and-summarise, not reasoning), **max 6 searches**, 6k max_tokens; scoring
  keeps effort `high` because that's the actual judgement call; and (b) **every run now
  PRINTS its real token count and dollar cost** per phase and in total, so a cost
  surprise can't recur. Overridable: `THESIS_RESEARCH_EFFORT`, `THESIS_MAX_SEARCHES`,
  `THESIS_RESEARCH_TOKENS`, `THESIS_SCORE_EFFORT`, `THESIS_SCORE_TOKENS`.
  Re-running the same stock the same day is **$0.00** (research is cached).
  Only runs when invoked manually — nothing schedules it. **Lesson: price the INPUT
  growth of a tool-loop, not just the output length.**
- Windows only: the CLI reconfigures stdout to UTF-8. The model writes `₹`, and cp1252
  raises `UnicodeEncodeError` at the *print* step — after the API has been paid for.

**NEEDS a one-time schema change** (schema isn't in the repo, per the Files-table note):
```sql
alter table watchlist
  add column if not exists thesis_score   int,
  add column if not exists thesis_verdict text,
  add column if not exists thesis_pillars jsonb,
  add column if not exists thesis_md      text,
  add column if not exists thesis_at      date;
```
The dashboard watchlist shows **Score** and **Verdict** as two columns next to the name
(`app.tab_watchlist`); both render **"—" until a thesis has been run** — a blank means
"not researched yet", which must never look like 0/14.

**Delivery:** Telegram — short verdict message + the full note as an attached `.md`
(`notify.send_telegram_document`). Lakshmi asked for a WhatsApp PDF; WhatsApp needs the
Business API (Meta business account, verified number, template approval, per-message
cost), so this uses the pipe we already own. Flagged, not silently substituted.

**Test:** `python dryrun.py thesis "Krishival Foods (XNSE:KRISHIVAL)"` — prints the note,
sends nothing, stores nothing.

## FY return target tracker (`fy_tracker.py`, Lakshmi + Vishal 04-Oct-2026)
Lakshmi wants **50% return this financial year**; Vishal and Abinaya the same. Vishal's US
book gets its own separate card on the US dashboard (50% a year, from its first buy).
**Measure — agreed with Vishal 04-Oct-2026: Modified Dietz, NOT annualised.** R = (V_end −
V_start − ΣF) / (V_start + Σ wᵢFᵢ); F = money into stocks (buys +, sells −), wᵢ = share of
the window each flow was invested. Broker deposits are irrelevant — only money that went
into stocks counts. **CAGR rejected** (treats every deposit as return). **XIRR rejected as
the tracker** (annualises a part-year: +20% in October reads ~+45%; it stays in the digest
for the long view). **Pace is compounding**, (1.5)^(days/365) − 1 — +22.7% at day 184, not 25%.
**Start value is rebuilt BACKWARDS** — holdings at start = holdings today − buys since +
sells since — priced at the start date's RAW close (our bhavcopy table, else NSE/BSE's own
file, cached in `.cache/bhav_closes_*.json`). Never from an early snapshot: those carry data
errors fixed later. 31-Mar-2026 was a market HOLIDAY — the holiday-republish guard rejects
that day's files and `close_on` walks back to the 30-Mar close (memoised per process).
**Windows:** Vishal from 1 April (his FY log verified complete 04-Oct-2026); Lakshmi +
Abinaya from the **10-Jul close** (live logging began 12/14-Jul; April–July needs their
31-Mar holdings + tradebook — then delete their `START_OVERRIDE` entries); US from the day
before the first buy. A window's target = the annual pace over the window's length
(Lakshmi's 10-Jul→31-Mar window = 34.1%).
**Fail-safe (House Rule #2):** a position NEGATIVE at the start, an unpriced opening
holding, or a start-price vs first-trade ratio outside 0.5–2× with no bonus lot logged
(an unlogged split/bonus) → NO number; the card and digest name what to fix.
**Log fixes made 04-Oct-2026 to make the backwards rebuild valid (backup
`outputs/transactions_backup_2026-10-04.json`):** pf1 — Rashi id439 qty/price swapped
(865 @ 29 → 29 @ 865); HBL 22-Jul and Welspun 26-Aug sales logged twice (Mark-as-Sold copy
+ INDmoney-rebuild copy; legacy copies deleted, realised links moved). pf2 — LT Foods
entered twice (invalid ticker "LT FOODS" three buys + a consolidated LTFOODS re-entry; the
re-entry deleted, ticker fixed); Indo-MIM ticker spelling. pf3 — Texmaco wrong-ticker
duplicate deleted; Jyoti CNC 525 @ 972.47 entered in Abinaya's book then re-entered in
Lakshmi's (Abinaya copy deleted). **Venky's (resolved 04-Oct-2026, Vishal: "it's only Lakshmi's"):** Abinaya's 250 @ 1,759 + 100 @ 1,654.84 were a wrong-book entry — deleted. **Lesson: the dashboard's add/delete flow leaves orphan transactions when
a holding is re-entered under another ticker or book — the backwards check finds them.**
First readings 04-Oct-2026: Vishal +50.6% (₹7.6L) vs pace +23.1%, SC250 +23.1% same window —
target already reached; Lakshmi +3.4% vs pace +10.0% (SC250 −2.9%); Abinaya +17.2% vs pace +10.0%; household
+8.1%; US +3.1% vs +1.2% (QQQ +1.1%).

**Abinaya's Lehar log corrected 04-Nov-2026 (backup `outputs/lehar_pf3_backup_2026-11-04.json`).** Vishal/Lakshmi confirm 4,450 is the whole position, but the log implied 8,950 before August: a 4,461-share "sale" on 07-Aug priced at the 06-Aug close (₹236.45, the form's pre-fill), then a holding re-added on 21-Aug as 4,450 @ ₹246.84 dated Oct-2025 when the stock was ₹204. The sale was never undone. Now: the phantom buy is deleted, the sale is 11 shares (4,500 bought − 39 sold − 4,450 held; their date and price are unverified), and a false ₹47,375 realised loss is gone. The trail is linked to holding 212. **Same trap as the Texmaco/Venky's orphans: "re-adding" a holding after a mistaken Mark-as-Sold leaves the sale standing.**

**PARTIAL EXCHANGE FILE PAUSED THE CARD (04-Nov-2026, Lakshmi's dashboard listed 15 stocks as "no close found for 10 Jul").** Those 15 were held on the start date and sold before the 01-Sep backfill, so `sme_daily_prices` never had them and `close_on` fell through to a live download on the web service.
- **The bug:** `_file_closes` treated NSE-failed + BSE-OK as the whole day, saved it to `.cache` and memoised it for the process, so one failed NSE download stuck until the next restart. Reproduced with the exact 15 names. The server's own log wasn't available, so the NSE failure itself is inferred.
- **Code fix:** only a day with both exchanges is written to disk, a partial cached file is ignored, and an incomplete day is retried after `FILE_RETRY_SECS` (10 min; the card's own cache is 1 hour). The message now says the file didn't download instead of blaming the trade log.
- **Data fix:** the start-date closes for every such name (pf1 10 on 30-Mar; pf2 + pf3 26 on 10-Jul) are stored in `sme_daily_prices`, checked against the file. With both downloads disabled all three books give identical numbers. These lone rows are harmless: the exit audit reads only dates after the sale, and `signals` needs `MIN_BHAV_*` rows before trusting a series.
- **`monthly_returns.computed_at` is the row's first insert, not its last update** (the upsert doesn't send it), so it can't be used to judge freshness.

**GROWTH MODE for Vishal's India book (05-Oct-2026).** After walking through why the
tracker's ₹7.6L exceeds his dashboard's realised + unrealised (₹5.53L — the dashboard
measures from PURCHASE price, so the first ₹2.1L of this year's recovery only cancels the
31-March paper dip on the 18 carried-in stocks), he asked to drop the 50% target for his
own book: *"make it an evolving number... see how much I can push for the year"*.
`TARGET_PCT[1] = None` → `app._render_fy_growth`: growth this FY (₹ and %), change since
the last weekly snapshot (`fy_tracker.week_change` = compute at that Friday with the
snapshot's value), Smallcap 250 same period, and "started at / added / worth today".
Digest block likewise. Lakshmi, Abinaya and the US book keep the 50% target.
`compute()` now builds start holdings from ALL trades since the start but the return only
from trades up to `end`, so a past `end` is valid (it requires `v_end` for that day).
Weekly trail for pf1: 11-Sep ₹7.73L · 18-Sep ₹7.72L · 25-Sep ₹8.53L · 02-Oct ₹7.63L.
**How to explain the two numbers to Vishal (what finally landed):** "bought at 100, fell to
80 by 31 March, sold at 110 → realised profit 10 (dashboard, tax), growth this year 30
(tracker); the first 20 only cancelled the dip." And the ₹51L "bought" / ₹42L "sold" are
TURNOVER (the same rupees recycled ~4-5×), not capital — fresh money added = ₹9.2L.

## Stock-setups scanner (`scanner.py`, Vishal + Lakshmi 01-Nov-2026)
Finds NEW stocks to enter (not our holdings) and posts them to the **"New Stock Setups" group, chat_id -5153372612** (`notify.GROUP_CHAT_IDS["setups"]`, env override `TELEGRAM_CHAT_ID_SETUPS`). It is a plain group: if Telegram upgrades it to a supergroup the id changes to -100… and sends fail until updated.
- **Data:** NSE `sec_bhavdata_full` daily files since Nov-2021, cached in `.cache/scan/days` (~160 MB; the Actions cache on GitHub). The holiday-republish guard applies, and NSE's 08-Aug-2022 file is xlsx.
- **Splits/bonuses (House Rule #10):** taken from NSE's corporate-actions API, which answers a home IP only, so the list is COMMITTED in `data/corp_actions.json`. Ratios are read from the subject ("From Rs 10 To Rs 2" / "Bonus 1:1"), same-day actions multiply, and each is cross-checked against the real ex-date price step (512 actions, 0 mismatches). NSE's PREV_CLOSE is NOT adjusted on ex-dates, so don't derive factors from it. **Any >40% overnight move with no recorded action skips that stock from EVERY setup** (`gap_day`, last 260 sessions). A split newer than the saved list is caught that way, not mis-charted. Each run refreshes the last 120 days and merges them in memory. NSE answered GitHub on 01-Nov-2026 (if it stops, the job logs "refresh failed" and the gap guard covers it). The refreshed list is NOT saved back, so run `python scanner.py corp-actions` on Vishal's PC and commit `data/corp_actions.json` at least every ~3 months.
- **Universe:** EQ/BE, in NSE's EQUITY_L (no ETFs), NOT in the Nifty 100, 20-day average turnover ≥ ₹1 Cr. Cap labels come from the niftyindices lists; "—" = outside Mid150/Small250/Micro250. **If the index lists or EQUITY_L fail to download, the run stops** (large caps or ETFs would slip in silently).
- **Leader filter on every setup:** close > 50-DMA > 200-DMA, ≥75% of the 52-week high, 6-month return > the Smallcap 250 ETF.
- **Setups:**
  - multiyear: a weekly close above the highest weekly close of up to 5 years, unbroken ≥52 weeks;
  - breakout: a 6-week base ≤25% deep or a 12-week base ≤35%, on ≥1.5× 50-day volume; stop = the tighter of the base low and entry × 0.92;
  - pivot: a ≤10% 10-day range within 4% of a rising 21-EMA;
  - pullback: touched the 21/50-EMA and still ≤5% above it;
  - shakeout: undercut the 15-day low by ≥1%, then reclaimed;
  - gapup: ≥3% over the prior high, held, ≥2× volume;
  - forming: a tight ≤8% base on the 21-EMA, within 3% of its top (watch list).
- **Cadence (GitHub `setups` job; Vishal moved the list to Saturday 01-Nov-2026):**
  - **Saturday 08:41 IST:** the week's list as of Friday's close, top 5 per setup ranked fresh-first, plus "👀 Watch next week" (multi-year NEAR + forming), the stops/retests block and the scorecard.
  - **Mon–Fri 20:41 IST:** TRIGGERS ONLY (multi-year provisional daily cross, pivot, gap-up), silent when nothing fired. The same stock + setup is not re-posted within 14 days.
  - Measured over 20 sessions: plain base breakouts run 2–23 a day, so they stay on Saturday's list; triggers run 0–6 a day.
- **Past-entry bands (Lakshmi asked):** ≤3% fresh, 3–8% stretched, >8% chasing. Chasing names are NOT listed, only named in a footnote; a 22× gap-up already 18% past entry with an 18% stop isn't a trade.
- **Per stock:** what the company does (Screener "about", first sentence), cap and ₹ market cap, entry, stop (% from CMP), CMP vs entry, volume ×, % vs the 52-week high, P/E, run-rate P/E (CMP ÷ latest-quarter EPS × 4; a proxy, since there are no analyst forecasts), the setup's context, and 📌 if one of us holds or watches it. Screener is fetched only for the names printed (~1.5 s each); there are NO model calls.
- **Self-scoring (`scan_setups`):** every posted setup is logged after a successful send, giving:
  - ❌ a stop-hit note (once);
  - 🔁 "retest holding" when a breakout comes back to within 2% of its entry on <1× volume, 4–30 days after posting;
  - 4/8/13-week returns from the post-day close vs the SC250 ETF, summarised in Saturday's 📊 line once ≥5 are scored.
  - 🏆 "Beat the index" (`_beat_block`, Vishal 06-Dec-2026): under the 📊 line, the setups whose 4-week mark fell in the week just ended (posted 28–34 days before Friday) and beat the index: name, symbol, setup, return vs SC250, best first. Each post lands in exactly one week, so a name is listed once; a skipped Saturday run skips that batch.

  The table also dedups a re-run (same day + mode = skip). Without the table the job still posts but logs nothing and warns.
- **Needs a one-time table:**
  ```sql
  create table if not exists scan_setups (
    id bigserial primary key, posted_on date not null, symbol text not null,
    setup text not null, mode text not null, name text, cap text,
    entry numeric, stop numeric, close numeric, status text default 'open',
    status_on date, retest_on date,
    ret_4w numeric, bench_4w numeric, ret_8w numeric, bench_8w numeric,
    ret_13w numeric, bench_13w numeric, created_at timestamptz default now(),
    unique (posted_on, symbol, setup));
  ```
- **Run by hand:** tick-boxes `run_setups_now` + `setups_mode` (auto = deduped; weekly/daily = force). Locally: `ALERTS_DRY_RUN=1 python scanner.py run weekly --force` prints the message. `pyarrow` is installed in the job step only, not in requirements.txt (the Render web service doesn't need it).

## Monthly returns heatmap (Scorecard tab, Vishal 31-Oct-2026)
Broker-style grid: one cell per month (book %, index % in small grey beneath, hover for the lead/lag), with a compounded **Year** column and the index's year. `fy_tracker.monthly_returns` → table `monthly_returns` → `app.render_monthly_returns`.
- **Maths:** each month is its own Modified Dietz return, the same as `compute()` on a one-month window: (end value − start value − money put in) ÷ (start value + each flow weighted by its days in the month). Values are rebuilt BACKWARDS from today's holdings and priced at each month-end's raw close.
- **Year = the months compounded (TIME-weighted)**, like a broker heatmap. **The FY card is MONEY-weighted**, so they legitimately differ: Vishal's Apr–Oct compounds to ~+48% vs the FY card's +36.9%, because April's +32.5% came before most of the new money. The caption says so; don't "fix" one to match the other.
- **Where each book starts** (where the trade log is complete):
  - Vishal: day before his first trade, **10-Sep-2024**. His log was checked: 83/84 sales match the trade log, and the 84th (BMW 542669) was a Sunday date typo, fixed 28-Jun → 24-Jun.
  - Lakshmi and Abinaya: `START_OVERRIDE` (10-Jul).
  - US: from the first buy.
- **Benchmark:** the exact SC250 where stored (2026); before that the Smallcap 250 ETF (HDFCSML250), labelled per month. US: QQQ.
- **Fail-safe:** a month with an unpriceable stock or a negative share count is stored with NO return plus the reason, shown as "—" with the reason on hover. `BSE_BEFORE_NSE` maps names that traded only on BSE before their NSE listing (SG Finserve, NSE from 05-Aug-2025 → BSE 539199). Without it Apr–Jul 2025 valued the holding at zero (Apr read −6.2% instead of +4.9%).
- **Speed:** the dashboard only reads the table (1h cache), never prices on load. The WORKER recomputes all months nightly right after its bhavcopy store (subprocess, 20-min timeout, `monthly_ret_day` guard); GitHub's 20:00 bhavcopy job is the backstop. CLI: `python fy_tracker.py monthly` (print) / `monthly store` (~40 s for all four books with cached files).
- **Needs a one-time table:**
  ```sql
  create table if not exists monthly_returns (
    portfolio_id int not null, month date not null, ret numeric,
    index_ret numeric, index_label text, status text, note text,
    mtd boolean default false, computed_at timestamptz default now(),
    primary key (portfolio_id, month));
  ```

## Promoter pledge early warning + "Who's buying?" panel (Vishal 12-Oct-2026)
From his course's n8n "hacks" sheet. Evaluated all five; built the two that fit.
- **SCREENER HEADER REDESIGN BROKE ALL FUNDAMENTALS (found 12-Oct-2026).** The `<h1>`
  now wraps a logo `<span>`/`<img>` around the company name, so
  `_identity_ok`'s `<h1>([^<]+)</h1>` matched nothing → every page read as '' → every
  ticker REJECTED. The nightly job logged **"stored 0/55"** (09-Oct) / "0/60" (05-Oct)
  and exited green; the dashboard kept showing the last good values, so nobody noticed.
  Fix: `screener_data._page_company` (h1 text with tags stripped, `<title>` fallback).
  **`fundamentals.py` now exits 1 when < `MIN_STORED_SHARE` (50%) of tickers store**, so
  GitHub marks the run red and emails the owner — a 0/55 can never be silent again.
- **Screener no longer prints a "Pledged percentage" row** in the shareholding table.
  Pledge appears only in its auto 'Cons' list: *"Promoters have pledged 56.0% of their
  holding."* — ONE current value. `screener_data.shareholding` parses that (absent =
  'not flagged', never 0 — House Rule #2). The thesis scorecard's pledge check had been
  reading nothing since the change; same fix repairs it.
- **We keep our own pledge history**: `fundamentals.shareholding_payload` appends
  `[date, pct]` to `shp_trend.pledge_hist` whenever the value changes (one bulk read of
  yesterday's trends per run, not per ticker). `fundamentals.tracked_tickers` now covers
  the WATCHLIST too (pledge matters most before you buy).
- **`alerts.run_shareholding_alerts`** (CLI `shareholding`, dry-run `shareholding`): one
  Telegram to the Lakshmi group after the nightly fundamentals step (`if: always()`).
  Events: pledge appeared / up ≥`PLEDGE_CHANGE_PTS` 2 / down / no longer flagged, and
  promoter holding down ≥`PROMOTER_DROP_PTS` 2 in a quarter. Dedup in entry_alert_log
  kinds `SHP_PLG:<date>` / `SHP_PROMO:<quarter>`, written only after delivery. First run
  announces existing pledges once, records last quarter's promoter drops SILENTLY (stale).
  FLAGS ONLY — the course's "sell 50% immediately" is deliberately not automated.
- **Dashboard, speed-neutral (Vishal: "I don't want these additions to add slowness")**:
  `Promoter %` / `Pledge %` ride the EXISTING cached `get_fundamentals` query (falls back
  to the old column list if the migration is missing). Watchlist gets `Pledge %` next to
  Verdict via the same 6h-cached read. **`render_smart_money`** (holdings + watchlist) is
  behind an `st.toggle`, OFF by default — nothing under it runs until switched on: FII/DII/
  promoter latest + QoQ Δ from `shp_trend`, plus bulk/block deals and SAST/pledge filings
  already in `filings_seen` (no live NSE call). **Information only, never an alert.**
- **WHY the panel is info-only (measured 12-Oct-2026):** NSE's Reg-29 archive
  (`www.nseindia.com/api/corporate-sast-reg29`, answers from a home IP, NOT Render) had
  2,814 filings Apr→Oct; Indian-MF BUY filings in small/micro names ≈3.5/week, filed a
  median 6 days after the trade. 20 trading days AFTER the filing they did +0.0 pts vs the
  SC250 (48% beat, n=73); all institutional buys −1.4 (41%); sells +0.9 (39%). Public fund
  buying carried no edge, so it is context, not a trigger. 126 of those filings were
  lenders' trustees taking/releasing pledged shares — a pledge signal, not a fund one.
- **Bulk-deal "smart money" scanner: measured, NOT built (12-Oct-2026).** NSE's archive
  (`/api/historicalOR/bulk-block-short-deals?optionType=bulk_deals&from=&to=&csv=true` —
  the JSON form silently caps at 70 rows; `csv=true` is complete; home IP only) gave
  19,158 deals Apr→Oct. Institutional BUYS in small/micro names (prop/HFT excluded):
  382, ~14/week. 20 sessions after (from the NEXT close — deals publish EOD): all +0.4
  pts vs SC250, median −1.0, 46% beat (n=212 priced); Indian MF/insurer −0.6 (37%);
  the course's ≥₹10 Cr filter −0.1 (43%); "bought again within 2 weeks" −2.2 (45%).
  No edge after the deal is public. The existing held/watched deal alerts stay (info),
  and the deals show in the "Who's buying?" panel.
- **Not built:** sector rotation by PE (mean-reversion — buys falling sectors, the exact
  weak-state buy the 10-Oct review found loses −7 to −11 pts); the course's monthly
  MF-portfolio diff (12 days–3½ months stale, top-25 of flex-caps misses smallcaps,
  weights confuse price rises with buying). Tax-loss harvesting report: planned for Feb.
- **Needs a one-time migration:**
  ```sql
  alter table fundamentals_daily
    add column if not exists pledge_pct numeric,
    add column if not exists promoter_pct numeric,
    add column if not exists fii_pct numeric,
    add column if not exists dii_pct numeric,
    add column if not exists shp_period text,
    add column if not exists shp_trend jsonb;
  ```

## Trading scorecard (`metrics.py` + `app.tab_scorecard`, Vishal 22-Aug-2026)
*"If you can't measure, you can't improve"* — scores DECISIONS, not the market, from
CLOSED trades only. Lives in its own module so the dashboard and the digest can never
disagree (the two-code-paths problem that split the digest and dashboard twice).

**Headline pairing is win rate + payoff ratio; neither means anything alone.** Measured
22-Aug-2026: Lakshmi wins only **29%** of trades yet compounds, because winners average
**+49.3%** and losers **−7.4%** (payoff **4.31:1**), and he holds winners **136 days vs
56** for losers. That is textbook trend-following and the opposite of the retail norm —
without measuring it he would call himself a poor stock-picker; he is actually a good
loss-cutter. Vishal 53% / 1.73:1, Abinaya 47% / 1.77:1.

**DATA GOTCHA: `realised.pct_gain_loss` is stored as a FRACTION** (0.090 = 9.05%). The
dashboard's `"{:+.2%}"` format multiplies by 100 so it renders right there, but ANY plain
arithmetic on that column is 100x out. `metrics._clean` therefore recomputes the % from
`gain_loss / amount_invested` and never trusts the stored column.
Synthetic rows (the FY "Opening balance" entry) are excluded from every trade statistic —
otherwise a ₹9.1L non-trade shows up as the best trade ever made.

**Drawdown caveat:** computed from weekly `digest_history` value snapshots, so deposits,
withdrawals AND data corrections move it. Lakshmi's early 20-Jul snapshot (₹3.76 Cr vs
₹3.30 Cr now) makes the current −12% read look like a loss it isn't. Labelled on screen
as lived experience, not a pure return series; it gets more trustworthy as clean weeks
accumulate.

**XIRR IS NOW NET OF ESTIMATED CHARGES (`charges.py`, 22-Aug-2026), pre-tax.** We store
no charges, and the broker accounts are behind a login — but the RATE CARDS are public,
and for delivery equity the cost is almost entirely statutory (STT, stamp duty, exchange,
SEBI, GST are identical at every broker; only brokerage and DP fees differ). So each
transaction's cost is reconstructed from its amount, side and the broker's published
schedule. Buys are grossed UP and sells netted DOWN before the XIRR solve — not a flat %
shaved off the answer.
Rates verified 22-Aug-2026 from zerodha.com/charges, upstox.com/brokerage-charges and the
INDmoney card. Broker per portfolio: **pf1 INDmoney · pf2 Zerodha/Kite · pf3 Upstox**
(`charges.PF_BROKER`). Measured impact — **~0.12% of turnover, ~1 point of XIRR**:
Vishal 37.31→36.26, Lakshmi 45.03→43.85, Abinaya 53.24→52.43.
The dashboard shows the NET figure with gross in the tooltip. **It is an ESTIMATE and is
labelled as one everywhere** — current rates applied to past trades (statutory rates do
change), and it assumes delivery. To make it EXACT, import the broker P&L/tradebook
export, which itemises real charges.

## Exchange rule: NSE unless the company is BSE-ONLY (Lakshmi 16-Aug-2026)
*"Only add NSE since its updates are faster, unless a company is only listed in BSE."*
This is a DATA-QUALITY rule, not a preference, and the codebase already proves it:
NSE announcements come off the RSS feed **every 3 min**; BSE's own API is dead behind
an Akamai challenge, so BSE-only names are scraped from Screener **hourly** (~1h
latency). BSE live quotes are also what produced a bogus price and fired false stop
alerts (Kwality, 22-Jul-2026), and BSE/SME names need bhavcopy + corporate-action
adjustment that mainboard NSE doesn't.
**When adding: check screener.in — if the page shows an NSE symbol, use it.** The
"➕ Add to watchlist" form warns when BSE is selected. `alerts.BSE_TO_NSE` already
routes dual-listed names' FILINGS to NSE (Kwality→KPL, Time Technoplast→TIMETECHNO).
**Audit 16-Aug-2026:** watchlist is 100% NSE (13/13). Holdings carry 5 BSE entries —
CWD, Hemant Surgical, True Colors are genuinely BSE-only (correct), but **Shukra
Pharmaceuticals is dual-listed and trades on NSE as SHUKRAPHAR** while being held
under XBOM by BOTH Lakshmi (`XBOM:SHUKRAPHAR`) and Vishal (`XBOM:524632`) — a
candidate to move to NSE, though changing a holding's ticker also changes its price
history source, so do it deliberately, not casually.

## Lakshmi's exact rules (verbatim intent — don't paraphrase away the specifics)
- **Benchmark rule**: "If we are not beating [the index] by at least 2-5%,
  there's no point doing all this, we should just stop." This is WHY the
  digest has a colored verdict (green ≥5pts / amber 2-5pts / red <2pts) —
  it's answering his literal stop/continue question every week, not just
  showing a number.
- **Staged entry system ("TheWrap")**: weekly 10w/20w/40w EMA flowchart.
  States include EXIT, BE CAUTIOUS, MOMENTUM FADING, MAINTAIN/ADD, BULLISH
  SIGNAL, WAIT/WATCH, INSUFFICIENT DATA (<45wk history). Entries staged:
  10-DMA = tranche 1 (partial), 21-DMA = tranche 2 (final/full position).
- **Weekly vs index scorecard (23-Jul-2026, Lakshmi's preferred measure)**: the
  digest now shows, per portfolio, **our week's return (Δunrealised + profit
  booked that week) ÷ last week's value** vs the index over the SAME dates, and
  the weekly alpha. **Bar = `WEEKLY_ALPHA_BAR` 0.14 pts** ("what the best fund
  managers do"): ≥0.14 = must continue ✅, 0–0.14 = under the bar, <0 = behind.
  WHY it exists: he does not fully trust XIRR because it depends on buy dates he
  part-guessed — and we measured that (a ±30-day date error swings his XIRR
  50%→117%; Abinaya's alpha can even flip GREEN→RED). The weekly comparison is
  **independent of entry dates**, so it's the honest read. Keep BOTH; XIRR stays
  for the long view. Caveat: it compares snapshot-to-snapshot, so if a holding
  was unpriced in one week and priced the next, that shows up in the delta.
- **WoW picks the newest snapshot that is ≥`MIN_WOW_DAYS`(4) old — it does NOT just
  take the latest one (22-Aug-2026).** The 08-Aug sub-week guard originally NULLED a
  too-recent snapshot, which broke every off-cadence run: regenerating the digest the
  morning after it had already run showed "baseline set this week" on every metric even
  though the previous week's snapshot sat one row below in the table (Vishal: *"you have
  the snapshot of last week, why can't you compare?"* — he was right). The query now
  pulls the last 8 snapshots and walks back to the first real week, logging which one it
  chose. Friday's scheduled run is unaffected (its newest prior IS ~7 days old); ad-hoc
  re-runs now compare properly instead of silently degrading to a baseline.
- **Profit booking framework**: tiers at +50% / +100% / +150% — digest
  flags when a stock CROSSES a tier this week (not just "is above").
- **YTD realised P&L on the Indian FY (Lakshmi 23-Jul-2026)**: the dashboard's
  "Realised" KPI and the Realised tab show profit booked **1 Apr–31 Mar TO DATE**
  (`signals.fy_bounds`), auto-resetting each 1 April; all-time realised moves to
  the tooltip / a secondary line. Window is [FY-start, today] — capped at today so
  a future-dated sale (there's one bad row, 2026-12-01) can't inflate "to date".
  NOTE: FY-to-date can exceed all-time when earlier FYs were net-negative (true
  for Vishal). Also shown per-portfolio in the weekly digest ("Realised · FYxx-yy
  (to date)"). Data hygiene: Vishal's portfolio has 4 FUTURE-dated realised rows
  (ids 9–12, sale_date Sep/Dec 2026) — entry typos; the "to date" cap excludes
  them, but they should be corrected in the realised table.
- **FRIDAY SNAPSHOT IS RE-STAMPED SATURDAY 06:30 IST (`alerts.run_snapshot_refresh`,
  Vishal 22-Aug-2026).** He enters the week's trades LATE on Friday night — after the
  21:00 digest has already run and stored its snapshot. That stale snapshot then became
  next Friday's comparison baseline, so a whole week got measured against a book that
  was already out of date when saved. His words: *"That is the close of the week,
  Friday. If I am doing it late, then it needs to be updated so that that number can be
  used to compare next Friday's close."*
  The Saturday job re-computes and upserts the row with **snap_date = FRIDAY** (conflict
  key is (portfolio_id, snap_date), so it REPLACES rather than adds) — the
  Friday-to-Friday cadence stays exactly 7 days and never becomes Sat→Fri. Verified
  22-Aug-2026: pf1's Friday row went ₹22,44,755/27 holdings → ₹23,53,794/30 holdings,
  and next Friday still reads 7 days. Manual tick-box: `refresh_snapshot_now`.
  **It reuses `run_digest`'s own computation with `SNAPSHOT_DATE_OVERRIDE` set, rather
  than re-deriving the money numbers** — two code paths answering the same money
  question is exactly how the digest and dashboard drifted apart twice.
  **Do NOT "fix" this by storing a Saturday-dated snapshot** — that yields a 6-day
  Sat→Fri window, which is the bug this replaced.
- **Weekly review habit**: reviews the portfolio Saturday mornings — this
  is WHY the digest moved from Sunday 10am to Friday 9pm (after Friday's
  close, so Saturday's review uses fresh data, not day-old).
- Wants delivery % as CONTEXT ONLY — it must never gate/change a flowchart
  state, only displayed alongside for the human to weigh.

## Feature request backlog, in Lakshmi's own framing
- **Volume spike alerts**: wanted something like a ScoutQuest alert he
  showed ("Capacite Infraprojects — 2.02x average volume") — built as
  pace-adjusted (scales partial-week volume vs a full week's average, so
  a Monday-morning spike doesn't need to wait till Friday to trigger).
  Threshold 2.0x, one alert per stock per group per day.
- **Watchlist entry alerts**: system was silently NOT alerting on
  watchlist stocks (only holdings) — a real gap Vishal caught by asking
  "how does the watchlist work in our system?". Now fires on 10/21-DMA
  zone touches and personal target-price hits (per-person, not a min() —
  an early bug suppressed one person's alert because of the other's
  deeper target; fixed to fire on ANY member's target).
- **Portfolio add-zone alerts + instant entry zones (21-Jul-2026, Lakshmi)**:
  (a) held stocks now get a 21-DMA (final add) alert — `alerts.check_holding_adds`,
  dedup kind ADD21, portfolio-scoped like everything else. (Lakshmi, 21-Jul-2026:
  holdings need ONLY the 21-DMA add signal, not the 10-DMA — that tranche-1 level
  stays a watchlist-only concern. Holdings table likewise shows 21-DMA only.)
  (b) the 10/21-DMA entry zones show automatically on both tabs (watchlist shows
  both 10+21-DMA; holdings shows 21-DMA) via cached `app.fetch_entry_zones` — the
  old watchlist "Check entry zones" button is gone. NOTE the "instant" Lakshmi
  wanted was for the TELEGRAM ALERTS (act fast to buy/sell), NOT dashboard load —
  the dashboard is review-only, a brief compute-on-load is fine; (c) CRUCIAL fix underneath: `signals.daily_entry_state` daily EMA math
  is now **bhavcopy-first** (`signals._fetch_daily`), Yahoo only for mainboard —
  the old Yahoo-only path silently skipped every SME name (same blind spot as
  rule #1). SME daily EMAs ride the split-adjusted bhavcopy read (House Rule 10).
- **AI filing summaries**: inspired by ScoutQuest's format (headline +
  bullet gist). Built using Claude reading the filing PDF NATIVELY (base64
  document block) rather than text-extraction — handles scanned/image PDFs
  that a text-extraction pipeline (pypdf) could not. Cost-capped at
  10 summaries/run, 20MB/PDF max.
- **NOT YET BUILT — discussed 20-Jul-2026**: Vishal found a competitor
  (myalerts.in) whose results-filing summaries use a TYPED template
  (Revenue/EBITDA/EBITDA-margin/PAT/EPS, each with YoY AND QoQ deltas,
  segment-level breakdown) rather than generic bullets. Agreed direction:
  classify each filing by TYPE first (results / order win / fund-raise /
  pledge change / acquisition / auditor-resignation / capex / dividend),
  then apply a type-specific extraction template. Results filings contain
  the prior-period comparison columns already, so YoY/QoQ can be computed
  from the single PDF Claude already reads — no historical DB needed.
  Pledge changes and auditor/CFO resignations should get an urgent
  emoji/flag (classic smallcap red flags). Separately, myalerts.in also
  does bulk/block-deal and insider-trading alerts — DIFFERENT data feeds
  entirely (not filings), same bhavcopy-style daily-file pattern, not
  started. This whole item is the natural "next session" build.

## Detailed debugging war stories (context for why the rules above exist)
- **Bogus live quote fired false stops (22-Jul-2026)**: Yahoo's `fast_info`
  returned ₹498.65 for Kwality (`539997.BO`) while the stock was really ~₹2,689.
  That single wrong number fired BOTH a false loss-stop ("-42% below cost") and a
  false trailing-stop ("-82% from peak") on a holding that is actually UP ~210%.
  The peak and cost were fine — only the live CMP was garbage. Root cause: the
  DASHBOARD had a plausibility guard (`MAX_PLAUSIBLE_MOVE`) but the ALERT engine
  did not, so `_live_quotes` was trusted blindly. Fix: `alerts._sane_quotes`
  rejects any live quote >25% from the last daily close (Indian circuits are
  5/10/20%, so beyond that it's garbage, not a move) and logs WHY; the ticker is
  simply skipped that cycle. **Lesson: every NEW consumer of a flaky source needs
  its own sanity check — porting the logic isn't enough, you must port the guard.**
  Follow-up worth doing: BSE-numeric holdings (539997 Kwality, 542669, 532856…)
  are priced by YAHOO, not bhavcopy — adding them to `SME_STOCKS` would own that
  data properly (rule #1) instead of trusting Yahoo for BSE names.
- **SME pricing bug**: Yahoo served STALE/WRONG prices for 5 of 6 SME
  stocks (e.g. CWD showed a fake ₹1,180 vs real ₹311) while PORTFOLIO
  TOTALS coincidentally still matched Kite — only caught via PER-STOCK
  reconciliation against the broker statement. Totals can lie by
  coincidence; always reconcile stock-by-stock, not just in aggregate.
- **The 5.5-hour backfill**: adding ONE new fragile fetch (index CSV)
  inside the existing per-day loop of a ~490-day backfill meant EVERY
  iteration paid a 20s hang on top of normal work. Lesson became rule #4
  above. The fix was a dedicated fast `index-backfill` mode isolated from
  the main backfill, tested via `check` mode first.
- **NSE benchmark hunt**: tried nsearchives host (503s) → tried nseindia
  legacy `ind_close_all` CSV (uniform 404 across 500+ dates, confirmed
  discontinued around their July-2024 format changes) → Yahoo `^CNXSC`
  (empty, then a useless 1-day stub that produced a nonsensical "-0.0%"
  index return and a fake "alpha = entire XIRR") → landed on
  HDFCSML250.NS/MOSMALL250.NS ETF proxies priced via the ALREADY-WORKING
  daily bhavcopy job. Total resolution took 3 real days across several
  false starts — the lesson each time was "verify against the actual file
  response, don't trust that a fix worked just because code deployed
  without errors."
- **Global-declaration SyntaxError**: `ast.parse()` did NOT catch a
  Python "name assigned before global declaration" error — only a full
  `compile()` did. Now use `compile(src, filename, "exec")` as the
  stricter verification step for any file with `global` statements.
- **Filing feed rewrite**: the original per-symbol NSE announcement fetch
  hit `www.nseindia.com`'s API, which stonewalled Actions' IP with 60/60
  read-timeouts (the whole filings feature was silently dead for a
  stretch). Rewrote to pull the ENTIRE feed once via
  `nsearchives.nseindia.com/content/RSS/Online_announcements.xml` (RSS,
  same friendly host bhavcopy uses) and filter client-side by symbol,
  title-anchored (`^SYMBOL\b`) to avoid short-symbol collisions (e.g.
  "TCL" matching inside unrelated text). BSE announcements needed an
  explicit date range param (empty dates now return "No Record Found!"
  even for valid scrip codes) and numeric-scrip-code mapping (XBOM
  symbols aren't valid API params, only their numeric codes are).
- **Chunked Telegram dispatch**: original filings sender capped output at
  `alerts[:15]` — silently dropping any 16th+ filing on a busy day AND
  risking exceeding Telegram's 4096-char message limit on fat AI-gist
  messages (could have lost an ENTIRE day's batch, not just excess).
  Replaced with character-budget-based chunking (~3500 chars/message,
  splits into as many messages as needed, nothing ever dropped).

## Environment / access notes
- Vishal is non-technical, Windows, now using **VS Code + the official
  Claude Code extension** (chosen over Claude Desktop's Code tab and over
  Google Antigravity — decided 21-Jul-2026 for staying on native Claude
  with a visual file tree).
- Local repo cloned via GitHub Desktop to a folder on his PC; this
  CLAUDE.md sits at that folder's root alongside app.py.
- Git workflow going forward: Source Control panel in VS Code (stage →
  commit message → Commit → Sync/Push) — replaces the manual
  copy-paste-upload-to-GitHub dance used throughout this chat's history.

## Testing alerts safely (no Telegram spam) — `ALERTS_DRY_RUN`
Set env `ALERTS_DRY_RUN=1` and (a) `notify.send_telegram`/`send_email` PRINT the
message instead of delivering, and (b) `alerts.sb()` returns a READ-ONLY client
so NO dedup/state row is written (a real dry-run must not mark items "seen" or
the next scheduled run would skip them). Two ways to use it:
- **Locally:** `python dryrun.py <mode>` (reads .streamlit/secrets.toml, sets the
  flag). Tests logic + data fetches + exact message text from your own IP.
- **Real Actions env:** the `workflow_dispatch` **dry_run** tick-box sets
  ALERTS_DRY_RUN for that run — proves the datacenter-IP data fetches (BSE/Yahoo)
  and secrets without sending. Scheduled runs are never dry (input is empty).

When something fails: (1) check the log says WHY, not just THAT it failed
— if it doesn't, that's a logging gap to fix first; (2) verify against the
real exchange file/API response before trusting docs or search results;
(3) prefer a 2-minute diagnostic (`bhavcopy.py check`) over a long backfill
when testing something new; (4) "did the file I think is deployed actually
get uploaded" is always worth checking before deeper debugging — several
bugs this session were stale-file issues, not logic issues.