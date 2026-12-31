---
feature-id: feat-home-screen-tiles
title: Home Screen tiles
category: New Capability
status: in-progress
created: 2026-12-31
last-updated: 2026-12-31
surfaces: page:/, page:/food, view:tasks.vw_task_summary_chart, table:logging.health_checks, table:food.diary_entries, table:activities.activities, table:health.body_composition_raw
points: 15
request: .features/descriptions/feat-home-screen-tiles.md
---

# Design: Home Screen tiles

## Resume Here
**progress:** 7/7 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `page:/` (lineage: renders `HomePage`): `frontend/pifitness/src/app/page.tsx:16-55` — renders `IsrcDupeHomeBanner` and `QUICK_LOG_BUTTONS` (`frontend/pifitness/src/lib/types/home-contract.ts`); replace placeholder `"Wow, such empty"` layout with a responsive tile grid (`360x740` and `448x875`).
- `view:tasks.vw_task_summary_chart` (lineage: columns include `task_id`, `task_name`, `consecutive_failures`, `is_active_failure`, `last_failed_utc`, `last_failure_message`): read by `backend/pifitness/admin/queries.py::get_task_summary_chart()` and frontend hook `useTaskSummaryChart()` in `frontend/pifitness/src/hooks/useAdmin.ts:466-472` — already wired for B2.
- `table:logging.health_checks` (lineage: columns `check_id`, `check_time_utc`, `check_name`, `status`, `value`, `message`; written by `backend/pifitness/worker/backend_tasks.py::run_health_checks()` called from `nightly_maintenance`): zero downstream readers currently — needs a new read query/endpoint for B3.
- `table:food.diary_entries` (lineage: columns `entry_id`, `name_snapshot`, `kcal`, `logged_at`, index `ix_diary_day`): written via `backend/pifitness/food/queries.py::log_diary_entry()`; read by new calorie-deficit query for B4.
- `table:activities.activities` (lineage: columns `activity_id`, `activity_name`, `calories`, `calories_bmr`, `start_time_utc`, `end_time_utc`, `duration_s`): populated by `staging.activities_flatten`; read by new calorie-deficit query for B4.
- `table:health.body_composition_raw` (lineage: columns `ts_utc`, `weight_total_g`, `fat_pct`, `weight_muscle_g`, `water_pct`): populated by `staging.body_composition_flatten`; read by adaptive base-rate calculation for B4.
- `page:/food` (lineage: renders `FoodPage`): `frontend/pifitness/src/app/food/page.tsx:22-124` — food logging lives under `Diary`, whose top `+` button swaps in the standalone `frontend/pifitness/src/app/food/components/AddEntry.tsx` component. Reusing `AddEntry` on `/` matches the diary `+` behavior with no changes to `/food`.
- Nearest patterns: `frontend/pifitness/src/app/components/IsrcDupeHomeBanner.tsx` (conditional home alert), `backend/pifitness/admin/queries.py` / `router.py` (DB health read endpoint), `backend/pifitness/health/queries.py` / `router.py` (calorie deficit endpoint).
- Principle docs: `docs/UI_PRINCIPLES.md` (frontend), `docs/ARCHITECTURE.md` (backend), `docs/DATABASE_PRINCIPLES.md` (database).

### Approach
- Build the home screen around a modular tile registry/config (id, component, visibility predicate) so future tiles and time-of-day display rules plug in without reworking `page.tsx`; for now all active tiles show at all times of day (conditional tiles hidden when healthy/empty).
- Keep `IsrcDupeHomeBanner` and move Coffee/Smoothie quick-log buttons into a tile with a `+` button that opens the existing `AddEntry` component directly (same flow as the Food Diary `+` button, zero edits to `/food`).
- Add a conditional failing-tasks tile backed by `useTaskSummaryChart()` filtering `is_active_failure === true` (hidden when `N === 0`), opening a detail sheet/modal with consecutive failure counts.
- Add a read endpoint returning the latest `logging.health_checks` row per `check_name` plus overall status (`ok | warn | critical | unknown`); render a database icon yellow (`warn`), red (`critical`), or black (`unknown`), hidden when `ok`. Clicking shows passing count (`X/Y`) and actionable per-check details.
- Add a read endpoint computing the adaptive base rate on demand from a 28-day rolling window of `food.diary_entries`, `activities.activities` (`calories - COALESCE(calories_bmr, 0)`), and `health.body_composition_raw` weight delta × 7,700 kcal/kg, falling back to a body-composition BMR formula (Katch-McArdle from latest `weight_total_g`, `fat_pct` fraction `0..1`, referencing `weight_muscle_g` when available) instead of a fixed constant; return rolling 24h net series starting at `0` at `now - 24h` in 96 × 15-minute buckets with multi-bucket activity burn splitting and food/activity event markers.

### Data and Migrations
- None (adaptive base rate computed on demand with body-composition formula fallback; no new tables or migrations).

### API Changes
- `(new)` `GET /api/admin/health-checks` (or under `/api/home/`): returns overall status/grade and latest rows from `logging.health_checks` per `check_name`.
- `(new)` `GET /api/health/calorie-deficit`: returns current active calorie deficit, estimated base rate (kcal/day), data-sufficiency flag, 96 × 15-minute series points for the last 24h, and food/activity event markers.

## Acceptance Criteria
- [ ] AC-1: Open `/` at `360x740` and `448x875` -> Home screen renders informative tiles via a modular tile registry (active calorie deficit, quick log, plus conditional failing-tasks and DB-health indicators when non-OK/non-zero) instead of the "Wow, such empty" placeholder (covers B1)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-2: Open `/` when background tasks have `is_active_failure = true`, then click the indicator -> Shows indicator icon with `<N> failing tasks` (hidden when N = 0); clicking displays each failing task with its `consecutive_failures` count (covers B2)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-3: Open `/` and click the DB health icon when overall status is not `ok` -> Hidden when `ok`; shows a database symbol colored yellow (`warn`), red (`critical`), or black (`unknown`). Clicking shows passing count (`X/Y`) and per-check status, value, message, and timestamp to determine next action (covers B3)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/admin/router.py`
- [ ] AC-4: Open `/` and click the active calorie deficit tile -> Shows current rolling-24h net active calorie deficit in kcal (positive after eating, negative when fasting or after a workout) using the on-demand 28-day adaptive base rate with body-composition formula fallback; clicking shows a rolling 24h line chart starting at `0` in 15-minute increments declining smoothly between events, splitting activities > 15 min across buckets, with hover/tap reference markers for food and activity events (covers B4)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/router.py`
- [ ] AC-5: In the quick-log tile on `/`, click Coffee, Smoothie, and `+` -> Coffee and Smoothie log their diary entries with confirmation text (same as before); `+` opens the same `AddEntry` flow as the top `+` button in the Food Diary without modifying `/food` (covers B5)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: the blank home screen (`/`) is replaced by a mobile-first tile grid with four capabilities — a failing-tasks indicator (with drill-down list), a database-health tile (with drill-down breakdown), an active calorie-deficit tile (with a 24-hour 15-minute-bucket line chart and event markers), and a quick-log tile containing the existing Coffee/Smoothie buttons plus a `+` button to add food. The existing `IsrcDupeHomeBanner`, the Coffee/Smoothie quick-log behavior (`food_id` 2 and 52), and all other screens stay unchanged. I am assuming: scope is exactly B1 to B5, and changes are limited to the home screen plus read-only backend endpoints it needs. Is this right? Default: yes, this is right.
  - **Answer:** Yes, but these are only the first few tiles to be added, so the design needs to promote modular capabilities, including a future where the home page will dynamically display different tiles at different times of day. For now, just these tiles, displayed at all times of day (or only when there are failing tasks)
  - **Decision:** Confirmed scope B1–B5 with a modular tile registry supporting future time-of-day visibility rules; for now all initial tiles display at all times of day (conditional indicators hidden when healthy/zero).
  - **Rationale:** Establishes agreed scope and confirms `IsrcDupeHomeBanner` stays and no other screens are modified.
  - **Status:** resolved

- **OQ-2** Adaptive base-rate calculation and storage
  - **Question:** Should the adaptive base rate (kcal/day) be (A) computed on demand from a 28-day rolling window of `food.diary_entries`, `activities.activities` (using `calories - COALESCE(calories_bmr, 0)` so base rate is not double-counted), and `health.body_composition_raw` weight delta × 7,700 kcal/kg (falling back to 2,000 kcal/day if fewer than 7 days or 2 weigh-ins exist), or (B) persisted in a new DB table updated by a background task? Default: A (on-demand 28-day window, 2,000 kcal/day fallback, no migration).
  - **Answer:** On demand, but instead of using the 2,000 kcal/day fallback, can create an fall back to a table or formula that references the current body composition (weight, fat_pct, muscle_pct)?
  - **Decision:** Compute on demand from a 28-day rolling window with no DB migration; when insufficient data exists, fall back to a body-composition BMR formula (Katch-McArdle using `weight_total_g`, `fat_pct`, and referencing `weight_muscle_g` when available) instead of a fixed 2,000 kcal/day constant.
  - **Rationale:** Choosing B adds a database migration, a worker task update, and a backfill/initialization path; choosing A keeps the change read-only and easy to tune.
  - **Status:** resolved

- **OQ-3** 24-hour active calorie deficit baseline and event markers
  - **Question:** Should the 24-hour line chart start at `0` at `now - 24h` (rolling 24h net balance) with linear 15-minute decay (`base_rate / 96`), proportional multi-bucket splitting for activities longer than 15 minutes, and hover/tap tooltip markers for food and activity events, or should it reset at local midnight instead? Default: rolling 24h starting at `0` at `now - 24h` with hover/tap markers.
  - **Answer:** Rolling 24 hours
  - **Decision:** Use a rolling 24-hour window starting at `0` at `now - 24h`, with 15-minute linear decay (`base_rate / 96`), proportional multi-bucket activity splitting, and hover/tap tooltip markers.
  - **Rationale:** Changes the chart's X-axis start, the displayed headline number on the tile, and AC-4 verification.
  - **Status:** resolved

- **OQ-4** Database health tile grade/label
  - **Question:** `logging.health_checks` stores per-check statuses (`ok | warn | critical`) with no numeric score. Should the tile show a simple status label derived from the latest run of each `check_name` (`OK` / green if all ok, `WARN` / amber if any warn, `CRIT` / red if any critical, `Unknown` if empty) plus passing count (`X/Y`), or a numeric 0–100 score? Default: status label (`OK` / `WARN` / `CRIT` / `Unknown`) plus `X/Y` passing count.
  - **Answer:** Status icon -- a database symbol that is yellow or red or black if warn, crit, unknown respectively. Clicking on the icon shows the passing count and other information useful to determine the next action. Database symbol does not show if OK.
  - **Decision:** Render a database icon colored yellow (`warn`), red (`critical`), or black (`unknown`), hidden when `ok`; clicking opens the passing count (`X/Y`) and actionable per-check breakdown.
  - **Rationale:** Determines the tile readout and whether a weighting formula is needed for AC-3.
  - **Status:** resolved

- **OQ-5** Failing tasks tile when 0 tasks are failing
  - **Question:** When `tasks.vw_task_summary_chart` has 0 rows with `is_active_failure = true`, should the failing-tasks indicator be hidden (matching `IsrcDupeHomeBanner`) or always visible as a green `0 failing tasks` tile? Default: hidden when N = 0.
  - **Answer:** Hidden when there are no failing tasks.
  - **Decision:** Hide the failing-tasks indicator when `is_active_failure` count is 0.
  - **Rationale:** Changes the home screen tile layout in the healthy state and AC-2.
  - **Status:** resolved

- **OQ-6** Quick-log `+` button destination
  - **Question:** There is no dedicated `/food-add` route; food logging lives at `/food` under the `'logging'` (`Diary`) tab. Should the `+` button simply navigate to `/food` with `activeSubPage = 'logging'` (no edits to `/food`), or also auto-open the `AddEntry` modal (which requires a small edit to `Diary.tsx`)? Default: navigate to `/food` with `activeSubPage = 'logging'` (no edits to `/food`).
  - **Answer:** It should function the same way as the plus button at the top of the food diary.
  - **Decision:** Reuse the standalone `AddEntry` component directly from `/` so the `+` button behaves identically to the Food Diary's top `+` button with no changes to `/food`.
  - **Rationale:** Keeps section 3 ("no changes to any other screen besides the home screen") strictly honored or authorizes a small `/food` change.
  - **Status:** resolved

## Task Plan

### T01 Add DB health checks query and endpoint
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-3
- **Anchors:**
  - `modify`: `backend/pifitness/admin/queries.py` `get_db_size_breakdown`
  - `modify`: `backend/pifitness/admin/router.py` `get_db_size_breakdown_endpoint`
- **Detail:** Add a read-only query and endpoint returning the latest `logging.health_checks` row per `check_name`, overall status, and passing/total counts.
  Interface: `get_latest_health_checks() -> Dict[str, Any]` returns `{"overall": "ok"|"warn"|"critical"|"unknown", "passing_count": int, "total_count": int, "checks": list[dict]}`.
  Interface: `GET /api/admin/health-checks` returns the dict from `get_latest_health_checks()`.
  Finding: `logging.health_checks` columns are `check_id`, `check_time_utc`, `check_name`, `status` (`ok|warn|critical`), `value`, `message`; written by `run_health_checks()` in `backend/pifitness/worker/backend_tasks.py`.
  Finding: Return `overall: "unknown"`, `passing_count: 0`, `total_count: 0`, `checks: []` when the table is empty.
  Finding: Follow `get_db_size_breakdown()` / `get_db_size_breakdown_endpoint()` pattern in the same files using `sql_to_dict`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/admin/router.py
- **Status:** complete

### T02 Add adaptive calorie deficit query and endpoint
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 3
- **Depends-on:** none
- **Traces-to:** AC-4
- **Anchors:**
  - `modify`: `backend/pifitness/health/queries.py` `get_sleep_data`
  - `modify`: `backend/pifitness/health/router.py` `get_sleep_data_endpoint`
- **Detail:** Add a read-only query and endpoint computing the on-demand adaptive base rate and rolling 24-hour active calorie-deficit series in 96 × 15-minute buckets.
  Interface: `get_calorie_deficit_24h() -> Dict[str, Any]` returns `{"current_deficit_kcal": float|None, "base_rate_kcal_per_day": float|None, "base_rate_source": "adaptive"|"body_comp_fallback"|"unavailable", "series": list[dict], "events": list[dict]}`.
  Interface: `GET /api/health/calorie-deficit` returns the dict from `get_calorie_deficit_24h()`.
  Finding: `food.diary_entries` has `kcal`, `name_snapshot`, `logged_at` (indexed by `ix_diary_day`); `activities.activities` has `activity_name`, `calories`, `calories_bmr`, `start_time_utc`, `end_time_utc`, `duration_s`.
  Finding: For the 28-day adaptive base rate, use active burn `GREATEST(0, COALESCE(calories, 0) - COALESCE(calories_bmr, 0))` and weight delta from `health.body_composition_raw.weight_total_g` × 7,700 kcal/kg when >= 7 days span and >= 2 weigh-ins exist.
  Finding: When insufficient adaptive data exists, fall back to Katch-McArdle BMR (`370 + 21.6 * lbm_kg`) from latest `health.body_composition_raw` (`fat_pct` is `numeric(4,3)` fraction `0..1`; use `weight_muscle_g` only if `fat_pct` is null); return `unavailable` if no rows exist.
  Finding: Start the rolling 24h series at `0` at `now - 24h`, subtract `base_rate / 96` per 15-minute bucket, add food `kcal` to its bucket, and split each activity's active calories proportionally across overlapping 15-minute buckets.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/router.py
- **Status:** complete

### T03 Add home tile types, API client methods, and hooks
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T01, T02
- **Traces-to:** AC-3, AC-4
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/types/home-contract.ts` `toLogEntryRequest`
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `getDbSizeBreakdown`
  - `create`: `frontend/pifitness/src/hooks/useHome.ts`
- **Detail:** Extend the home contract with DB health, calorie deficit, and modular tile registry types, wire the two new GET endpoints in `api-client.ts`, and add React Query hooks.
  Interface: `HealthChecksResponse`, `HealthCheckRow`, `CalorieDeficitResponse`, `CalorieDeficitPoint`, `CalorieDeficitEvent`, `HomeTileDefinition` in `frontend/pifitness/src/lib/types/home-contract.ts`.
  Interface: `API.admin.getHealthChecks(): Promise<HealthChecksResponse>` and `API.health.getCalorieDeficit(): Promise<CalorieDeficitResponse>` in `frontend/pifitness/src/lib/api-client.ts`.
  Interface: `useHealthChecks()` and `useCalorieDeficit()` in `frontend/pifitness/src/hooks/useHome.ts`.
  Finding: Keep `QUICK_LOG_BUTTONS` and `toLogEntryRequest` unchanged in `home-contract.ts`.
  Finding: Follow `useTaskSummaryChart()` in `frontend/pifitness/src/hooks/useAdmin.ts` for React Query hook style and `staleTime`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T04 Create conditional failing-tasks and DB-health home tiles
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T03
- **Traces-to:** AC-2, AC-3
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/components/home/FailingTasksTile.tsx`
  - `create`: `frontend/pifitness/src/app/components/home/DbHealthTile.tsx`
  - `planned` <- T03 `frontend/pifitness/src/hooks/useHome.ts` `useHealthChecks`
- **Detail:** Create the two conditional home status tiles with click-to-inspect drill-down modals/sheets using existing MUI icons and Tailwind dual-theme styling.
  Interface: `default export FailingTasksTile(): JSX.Element | null`.
  Interface: `default export DbHealthTile(): JSX.Element | null`.
  Finding: `FailingTasksTile` reads existing `useTaskSummaryChart()` (`frontend/pifitness/src/hooks/useAdmin.ts`), filters `is_active_failure === true`, returns `null` when 0 failing, and shows `<N> failing tasks` with drill-down listing `task_name`, `consecutive_failures`, `last_failed_utc`, and `last_failure_message`.
  Finding: `DbHealthTile` reads `useHealthChecks()`, returns `null` when `overall === 'ok'`, renders a database icon colored yellow (`warn`), red (`critical`), or black (`unknown`), and on click shows `passing_count / total_count` plus each check's `check_name`, `status`, `value`, `message`, and `check_time_utc`.
  Finding: Follow `IsrcDupeHomeBanner.tsx` styling for conditional home alerts and ensure modals fit cleanly at `360x740` and `448x875`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T05 Create active calorie deficit tile with 24h chart
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T03
- **Traces-to:** AC-4
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/components/home/CalorieDeficitTile.tsx`
  - `planned` <- T03 `frontend/pifitness/src/hooks/useHome.ts` `useCalorieDeficit`
- **Detail:** Create the active calorie deficit tile displaying the current rolling-24h net kcal and base rate, with a click-to-open modal containing a 24-hour `react-chartjs-2` line chart and event markers.
  Interface: `default export CalorieDeficitTile(): JSX.Element`.
  Finding: `chart.js`, `chartjs-adapter-date-fns`, and `react-chartjs-2` are already installed in `frontend/pifitness/package.json`.
  Finding: Show distinct marker points for food and activity events on the 96 × 15-minute bucket line with hover/tap tooltips displaying event name, time, and kcal.
  Finding: Handle loading, error, and `base_rate_source === 'unavailable'` states cleanly without crashing or showing `NaN`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T06 Create quick-log tile reusing AddEntry
- **Surface:** frontend
- **Skill:** react
- **Points:** 1
- **Depends-on:** none
- **Traces-to:** AC-5
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/components/home/QuickLogTile.tsx`
  - `read`: `frontend/pifitness/src/lib/types/home-contract.ts` `QUICK_LOG_BUTTONS`
  - `read`: `frontend/pifitness/src/app/food/components/AddEntry.tsx` `AddEntry`
- **Detail:** Move the Coffee and Smoothie quick-log buttons into a modular tile and add a `+` button that opens the existing `AddEntry` component directly on `/`.
  Interface: `default export QuickLogTile(): JSX.Element`.
  Finding: `AddEntry` is called in `Diary.tsx` as `<AddEntry onDone={() => { ... }} />` — reuse it directly with zero edits to `/food` or `Diary.tsx`.
  Finding: Preserve existing Coffee (`food_id: 2`) and Smoothie (`food_id: 52`) POST behavior via `toLogEntryRequest` and `API.food.logEntry` with brief confirmation feedback.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T07 Add modular tile registry and wire HomePage
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T04, T05, T06
- **Traces-to:** AC-1, AC-2, AC-3, AC-4, AC-5
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/components/home/tileRegistry.tsx`
  - `modify`: `frontend/pifitness/src/app/page.tsx` `HomePage`
- **Detail:** Add a modular tile registry supporting future time-of-day visibility predicates and replace the placeholder home screen layout in `page.tsx` with a responsive tile grid rendering the registered tiles while keeping `IsrcDupeHomeBanner`.
  Interface: `HOME_TILES: HomeTileDefinition[]` and `getVisibleHomeTiles(now?: Date): HomeTileDefinition[]` in `frontend/pifitness/src/app/components/home/tileRegistry.tsx`.
  Finding: Each registry entry defines `id`, `component`, and optional `visibleAt?: (now: Date) => boolean` so future time-of-day tiles drop in without editing `page.tsx`; all initial tiles omit `visibleAt` (shown all day, conditional tiles self-hide).
  Finding: Keep `IsrcDupeHomeBanner` at the top of `HomePage` and remove the `"Wow, such empty"` heading and inline quick-log buttons.
  Finding: Ensure the grid and modals remain readable with no horizontal overflow at `360x740` and `448x875`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
