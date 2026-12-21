---
feature-id: feat-recent-activity-unified-compare
title: Recent Activity: Unified Comparison Screen
category: Enhancement
status: in-progress
created: 2026-12-21
last-updated: 2026-12-21
surfaces: page:/activities/recent-activity, page:/activities/leaderboards, endpoint:GET /api/activities/report, endpoint:GET /api/activities/leaderboard/{segment_id}, endpoint:POST /api/activities/{activity_id}/postprocess, table:activities.activity_details_distance, table:food.diary_entries, view:activities.vw_report_segment_efforts, view:activities.vw_segment_leaderboard
points: 29
request: .features/descriptions/feat-recent-activity-unified-compare.md
---

# Design: Recent Activity: Unified Comparison Screen

## Resume Here
**progress:** 11/11 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `page:/activities/recent-activity`: `frontend/pifitness/src/app/activities/recent-activity/page.tsx` (`RecentActivityPage`, `CourseInfoBar`, `SegmentRow`, `LeaderboardScreen`); imports `CoursePathChart`, `ElevationChart`, `HeartrateChart` from `./components/ActivityReportCharts.tsx` and `EfficiencyBullets` from `./components/EfficiencyBullets.tsx`, plus `LeaderboardTable` from `../leaderboards/components/LeaderboardTable.tsx`.
- `frontend/pifitness/src/lib/types/activity-report.ts`: cross-surface TypeScript contract (`ActivityReport`, `ActivityReportHeader`, `ActivityReportSegment`, `ActivityReportCharts`, `ActivityReportNav`, `ActivityReportEfficiency`).
- `frontend/pifitness/src/lib/report-format.ts`: `formatAbsMSS`, `formatCardDelta`, `formatSegmentCount` (pure formatting helpers; currently uses positive=faster semantics from `vw_report_segment_efforts`).
- `endpoint:GET /api/activities/report`: `backend/pifitness/activities/router.py::get_activity_report` (747–897); calls `get_activity_report_target`, `get_activity_report_charts`, `get_activity_course_path`, `get_activity_report_efforts` in `backend/pifitness/activities/queries.py`.
- `endpoint:GET /api/activities/leaderboard/{segment_id}`: `backend/pifitness/activities/router.py::get_leaderboard_route` (963–1045); reads `activities.vw_segment_leaderboard` via `get_segment_leaderboard` (448–529). All 5 Leaders metric groups already exist on this view (47 columns including `cycle_name`, ranks, HR, VO2 max, resting HR, weight/fat/muscle, acute load, load %, sleep/awake, cadence, stride, GCT, vert osc, vert ratio, temp, altitude acclimation).
- `endpoint:POST /api/activities/{activity_id}/postprocess`: `backend/pifitness/activities/router.py::postprocess_activity_endpoint` (1273–1285) -> `backend/pifitness/activities/smoothing.py::activity_post_processing_steps` (297–428), which runs elevation/smoothing, `resample_activity_to_distance`, `build_activity_path`, and segment matching steps.
- `table:activities.activity_details_distance`: 1-row-per-meter resampled table (PK `activity_id, distance_m`; 22 columns including `elapsed_duration_ms`, `heartrate_bpm`, `elevation_m`, `elevation_m_smooth`, `cadence_spm`, `stride_length_cm`, `ground_contact_time_ms`). Written by `activities.resample_activity_to_distance`.
- `view:activities.vw_report_segment_efforts`: 20 columns; provides `all_time_rank`, `total_attempts`, `prior_delta_s`, `best_delta_s`, and prior-10 efficiency averages. Delta sign convention is **reference minus current** (positive = faster), whereas the design ref defines delta as **this run minus baseline** (negative = faster).
- `view:activities.vw_segment_leaderboard`: 47 columns; includes `altitude_acclimation_m`, `training_load_pct`, `heat_acclimation_pct`, `weight_lb`, `vo2_max_value`, sleep metrics, and form metrics.
- `table:food.diary_entries`: PK `entry_id`; includes `logged_at`, `kcal`, `caffeine_mg` (indexed on `ix_diary_day(logged_at, entry_id)`). Used to compute Nutrition metrics (`Caffeine, last 2 h`, `Calories, last 2 h`, `Calories, last 12 h`) relative to activity start time.
- `page:/activities/leaderboards`: `frontend/pifitness/src/app/activities/leaderboards/page.tsx` and `./components/LeaderboardTable.tsx`; untouched except where it reuses shared components modified for Recent Activity — update those call sites to adopt the new shared components and aesthetic.
- New `(new)` pure modules following `report-format.ts` pattern: `frontend/pifitness/src/lib/chart-scaling.ts` (scaling helpers) and `frontend/pifitness/src/lib/comparison-metrics.ts` (deltas, direction colors, neutral bands, Speed %, EF %, summary line).
- Gotcha: `npm run test` (Vitest) currently fails to start (Vite `configLoader` issue per `00-environment.md`).
- Gotcha: `docs/UI_PRINCIPLES.md`, `docs/ARCHITECTURE.md`, and `docs/DATABASE_PRINCIPLES.md` govern frontend, backend, and DB changes.

### Approach
- Pre-generate mile splits (from `activity_details_distance`), downsampled (~150–300 pt) HR/elevation series, nutrition lookback sums (from `food.diary_entries`), and comparison snapshots into additive `activities` storage during `activity_post_processing_steps` / leaderboard updates, and serve everything in one `GET /api/activities/report` request.
- Build pure frontend helper modules for chart scaling (`niceNum`, `niceTicks`, `niceDomain`, `robustRange`, `divergingCap`) and derived metrics/direction coloring (blue `#6cb2ff` better, orange `#ff9f5a` worse, gray neutral, true minus `−`, `–` missing, `n/a` unrecorded sensor).
- Replace `/activities/recent-activity` in place per `design-ref-recent-activity-unified-compare.md` with OQ-4/OQ-5 overrides: Elevation gain as 4th hero tile, `All-time` label (instead of `Best ever`), Nutrition group included, Effort distribution as a 1-minute-bucketed stacked bar chart (fastest lowest, only current activity colored), Rank medals (1–3), and "Find matching activities" modal. Keep bottom nav untouched; update `/activities/leaderboards` only where it shares modified components.
- Investigate `training_load_pct` and `altitude_acclimation_m` in `vw_segment_leaderboard`; show `–` if genuinely empty/unpopulated.

### Data and Migrations
- Additive migration(s) in `activities` schema (new table(s) and/or columns) to store precomputed mile splits, downsampled distance-aligned HR/elevation series, and comparison/nutrition snapshots populated during `activity_post_processing_steps` (and refreshed on leaderboard updates).

### API Changes
- Extend `GET /api/activities/report` response (`ActivityReport`) with baselines, all-metrics, effort distribution, mile splits, and baseline HR series (one request per run).
- Add `(new)` `GET /api/activities/search` (or query params on existing activities list) to power the "Find matching activities" modal (type + min/max distance mi, newest first), pending confirmation.

## Acceptance Criteria
- [x] AC-1: Open a run on the Recent Activity screen -> all stats from the five Leaders types appear on one scrolling page with no type dropdowns or tabs required (covers B1)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-2: View the top header -> shows course/activity name, date and time, prev/next/refresh/search buttons, and three verdict pills (Δ Prior, Δ Best, course rank with gold/silver/bronze medals for ranks 1–3, plain rank for 4+) (covers B2)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-3: Tap the magnifying glass in the header -> "Find matching activities" modal opens with Type chips, Min/Max distance (mi) inputs defaulting to ±0.5 mi around the current run, and newest-first matches; tapping a match loads that run (covers B2)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-4: View the hero card at 360×740 and 448×875 -> route map thumbnail on left (when GPS exists) and 2×2 tiles (Time, Pace/mi, Avg HR, Elevation gain) each showing value plus P (vs Prior) and B (vs All-time) deltas (covers B3)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-5: Tap baseline chips (Prior, Best cycle, Best 365, All-time; default All-time) -> HR overlay, Speed/Fitness/Efficiency card, and Scorecard update in place with no navigation or reload; hero tiles, Segments, All metrics, and Mile splits keep showing Prior and All-time (covers B4)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-6: View the Speed, Fitness, Efficiency card -> shows Speed % (0–100% track), Fitness (VO2 max & resting HR deltas), Efficiency % with raw EF caption, and a one-line plain-language summary (covers B5)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-7: View the Scorecard -> centered diverging bars for Pace, Efficiency, Avg HR, Cadence, Stride, GCT, and Weight on one shared typical-variation axis (percent fallback when <8 runs), overflow chevrons for clamped values, and true native value + delta labels (covers B6)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-8: View the Segments card -> shows whole-course summary row then each sub-segment with rank (medals for 1–3), shared-scale Δ Prior bar, Δ Prior, and Δ Best; tapping a row opens the embedded leaderboard (covers B7)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-9: Scroll to All metrics -> six grouped HTML tables with header scopes (Performance, Running form, Conditions, Fitness and body, Load and recovery, Nutrition: Caffeine last 2 h, Calories last 2 h, Calories last 12 h) showing This run, Δ Prior, Δ All-time (covers B8)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-10: Inspect deltas and missing values across all cards -> blue (`#6cb2ff`) is better, orange (`#ff9f5a`) is worse, gray is neutral/within band; true minus `−` always shown; null shows `–`, unrecorded sensor shows `n/a`; every number displays its unit (covers B9)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-11: View the HR and elevation chart -> this run's HR (15 s rolling median) with selected baseline HR as faint dashed overlay lined up by distance (mi), elevation fill in bottom third, median/max lines, ~150-point shared distance grid (covers B10)
  - auto: `python -m py_compile backend/pifitness/activities/router.py`
- [x] AC-12: View the Effort distribution chart and tap a block -> horizontal axis grouped in 1-minute buckets of overall time, with stacked distinct efforts per bucket (fastest effort lowest); only the displayed activity is colored; tapping a block shows which run it is (date, time, HR) (covers B11)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-13: View Mile splits at bottom of page -> Pace, HR, Δ Prior, Δ All-time per mile (partial last mile allowed) plus Avg row, highlighting fastest and slowest miles, precomputed from `activity_details_distance` during activity processing / leaderboard updates (covers B12)
  - auto: `python -m py_compile backend/pifitness/activities/queries.py`
- [ ] AC-14: Inspect all charts at 360×740 and 448×875 -> nice domains, minimum spans/floors, clamped outliers with overflow markers, and legible tick density (covers B13)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-15: Check known glitches -> no duplicate Gap, explicit "segment rank" vs "all-time rank" labels, unchanged values render gray (not red), and stuck Load % / Altitude acclimation values are fixed or displayed as `–` (covers B14)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [x] AC-16: Open a first attempt and a no-GPS/treadmill run -> first attempt hides all Δ UI; no-GPS hides map, segments, and distance overlay if no distance records; missing values render `–` without broken charts (covers B15)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: We are building a single-scrolling unified comparison screen for the Recent Activity view so you can review a run's headline stats, baseline comparisons, Speed/Fitness/Efficiency summary, normalized Scorecard, segments (with rank medals for 1–3), all five Leaders metric groups, HR/elevation overlay, effort distribution, mile splits (from `activity_details_distance`), and a "Find matching activities" search modal without leaving the page or using type dropdowns. The existing Leaders, Predict, Segments, Process, and Cycles screens and the bottom navigation stay untouched. I am assuming: scope is exactly B1–B15 plus the Rank medals and Find matching activities images; where `recent_activity.png` disagrees with `design-ref-recent-activity-unified-compare.md`, the design reference wins; and the delta sign convention on the new UI is `this run − baseline` (negative = faster). Is this right? Default: yes, this is right.
  - **Answer:** Yes this is right.
  - **Decision:** Scope confirmed: B1–B15 plus Rank medals and Find matching activities, design ref wins over wireframe except where OQ-4/OQ-5 override, delta sign is `this run − baseline` (negative = faster).
  - **Rationale:** Any scope change (adding/dropping sections or changing screens) reshapes the Architecture and ACs.
  - **Status:** resolved

- **OQ-2** Pre-generated data storage vs. no schema changes
  - **Question:** Section 3 says "Database schema changes or migrations: out of scope; propose them as open questions", while section 4 asks to pre-generate visualization data (including mile splits from `activity_details_distance`) during activity processing / leaderboard updates. Should we add additive database tables/columns to store precomputed splits, downsampled series, and comparison snapshots (populated in `activity_post_processing_steps`), OR keep zero schema changes and compute them on demand in `GET /api/activities/report`? Default: add additive precomputed storage (table(s) in `activities` schema) populated during `activity_post_processing_steps` and refreshed when efforts change.
  - **Answer:** Yes, we can create new tables or columns on existing tables as you believe are appropriate to aid performance. I would imagine any fields created are coming as part of the activity processing task or else part of the leaderboard generation or updates.
  - **Decision:** Add additive precomputed table(s)/columns in `activities` schema populated during `activity_post_processing_steps` and/or leaderboard updates.
  - **Rationale:** Determines whether Data and Migrations stays `None` or adds a migration + post-processing step (affecting AC-13 and backend performance).
  - **Status:** resolved

- **OQ-3** Replace `/activities/recent-activity` vs. keep old Recent view
  - **Question:** B1 says opening a run on the Recent screen shows the unified page, while Out of Scope says "The old Recent and Leaders views stay available." Should the unified screen replace `/activities/recent-activity` directly, OR should it live on a new sub-route / behind a toggle so the old Recent view stays reachable? Default: replace `/activities/recent-activity` in place while keeping `/activities/leaderboards` untouched.
  - **Answer:** Out of scope is wrong -- this replaces the entirety of the existing recent activity page. The leaderboard page remains untouched, except where leaderboard and recent activity were reusing combined code. If this is the case, ALSO change leaderboard to utilize any new or newly modified share components. If this results in UI/design changes, go ahead and make those based on the overal aesthetic of the newly designed recent activity page.
  - **Decision:** Replace `/activities/recent-activity` completely; update `/activities/leaderboards` only where it shares modified components, adopting the new aesthetic there.
  - **Rationale:** Changes routing, navigation links, and whether we maintain two Recent views in parallel.
  - **Status:** resolved

- **OQ-4** Wireframe vs. design reference differences
  - **Question:** Three items differ between `recent_activity.png` and `design-ref-recent-activity-unified-compare.md`: (a) the wireframe includes a Nutrition group (Caffeine 2h, Calories 2h/12h) not in the design ref; (b) the 4th hero tile is Elevation gain in the wireframe vs. VO2 max in the design ref; (c) Effort distribution is a histogram in the wireframe vs. a tappable avg-HR-vs-time scatter in the design ref. Confirm we follow the design ref on all three (no Nutrition, VO2 max tile, tappable scatter)? Default: yes, follow the design reference on all three.
  - **Answer:** Keep the nutrition section, keep the elevation tile instead of VO2 max, and keep the effort distribution. For the effort distibution, the horizontal axis is in one minute groupings of the overall time, and within that grouping the bar is stacked by distinct efforts, with the fastest effort within a group as the lowest. Only the displayed activity is colored on this chart.
  - **Decision:** Include Nutrition group (`food.diary_entries`), use Elevation gain as 4th hero tile, and render Effort distribution as a 1-minute-grouped stacked bar chart (fastest lowest, only displayed activity colored).
  - **Rationale:** Directly changes AC-4, AC-9, and AC-12, and whether nutrition tables must be queried.
  - **Status:** resolved

- **OQ-5** Baseline chip scope vs. fixed Prior/Best columns
  - **Question:** Per the design reference, the baseline chips (`Prior`, `Best cycle`, `Best 365`, `Best ever`; default `Best ever`) drive only the HR overlay, Speed/Fitness/Efficiency card, and Scorecard, while hero tiles, Segments, All metrics, and Mile splits always show both `Prior` and `Best ever`. Should we keep that split behavior, OR have the chips change every Δ column on the page? Default: keep the design reference split behavior (chips drive overlay, SFE, and Scorecard; tables/hero/segments always show Prior and Best ever).
  - **Answer:** Keep the split behavior -- but use the label/terminology of 'All-time' insated of 'Best Ever'
  - **Decision:** Keep the split behavior (chips drive HR overlay, SFE, and Scorecard; hero/segments/all-metrics/mile splits stay fixed) and label it `All-time` instead of `Best ever`.
  - **Rationale:** Changes AC-5 and the API payload / client state wiring for sections 3, 8, 9, and 11.
  - **Status:** resolved

- **OQ-6** Add unit tests for scaling and derived metrics?
  - **Question:** Add automated unit tests for the new scaling and derived-metrics logic? It guards domain/clamp math, neutral bands, Speed %, and EF % against regressions. Note: frontend Vitest currently fails to start (`configLoader` issue), so frontend unit tests would require fixing Vitest first or placing shared/mirrored pure tests in backend `pytest`. Default: no (rely on `tsc --noEmit`, `py_compile`, and manual UAT against §8 reference values).
  - **Answer:** No.
  - **Decision:** No new automated unit tests; rely on `tsc --noEmit`, `py_compile`, and manual UAT.
  - **Rationale:** If yes, adds `new test` lines to AC-14 (and clarifies whether to fix Vitest or test in Python); if no, keeps existing checks only.
  - **Status:** resolved

## Task Plan

### T01 Add precomputed activity comparison storage migration
- **Surface:** database
- **Skill:** postgres
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-11, AC-13
- **Anchors:**
  - `create`: `deploy/migrations/20261221000000_create_activity_comparison_cache.sql`
  - `read`: `deploy/migrations/20261127000000_f_report_header_all_activities_over_1000m.sql`
  - `pattern`: `deploy/migrations/20261215000000_create_enrich_schema.sql`
- **Detail:** Create an additive SQL migration defining `activities.activity_mile_splits` (PK `activity_id, mile_index`) and `activities.activity_report_cache` (PK `activity_id`) with `COMMENT ON TABLE` and `COMMENT ON COLUMN` for every table and column. Store precomputed mile splits (`distance_m`, `elapsed_s`, `pace_s_per_mi`, `avg_hr`, `is_partial`) and JSONB blobs (`series_json` for ~150–300 pt distance-aligned HR/elevation series, `nutrition_json` for 2 h caffeine / 2 h & 12 h kcal, `updated_at`).
  - Finding: Follow `deploy/migrations/` timestamp prefix pattern (`20261221000000_*.sql`); additive only, no destructive DDL.
  - Finding: `docs/DATABASE_PRINCIPLES.md` requires a `COMMENT` on every new table and column.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -c "import pathlib,sys; s=pathlib.Path('deploy/migrations/20261221000000_create_activity_comparison_cache.sql').read_text(); sys.exit(0 if 'COMMENT ON' in s and 'CREATE TABLE' in s else 1)"
- **Status:** complete

### T02 Add comparison cache, mile-split, baseline, and search queries
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** T01
- **Traces-to:** AC-11, AC-13
- **Anchors:**
  - `modify`: `backend/pifitness/activities/queries.py` `get_activity_report_charts`
  - `pattern`: `backend/pifitness/activities/queries.py` `get_segment_leaderboard`
- **Detail:** Add parameterized query helpers in `queries.py` to compute and upsert precomputed mile splits from `activities.activity_details_distance`, downsampled (~150 pt) distance-aligned HR/elevation series, and `food.diary_entries` nutrition lookbacks (2 h caffeine, 2 h & 12 h kcal before `start_time_utc`). Add read helpers for cached splits/series/nutrition, baseline efforts (`prior`, `best_cycle`, `best_365`, `all_time` excluding current run), course effort distribution rows, and activity search (type + min/max distance mi, newest first).
  - Interface: `compute_and_store_activity_cache(activity_id: int) -> None` computes and upserts `activities.activity_mile_splits` and `activities.activity_report_cache`.
  - Interface: `get_activity_mile_splits(activity_id: int) -> List[Dict[str, Any]]` returns cached mile splits (or computes on demand if missing).
  - Interface: `get_activity_report_cache(activity_id: int) -> Optional[Dict[str, Any]]` returns cached series and nutrition JSONB for an activity.
  - Interface: `get_course_comparison_baselines(segment_id: int, activity_id: int) -> Dict[str, Any]` returns `prior`, `best_cycle`, `best_365`, `all_time` rows and comparable history from `vw_segment_leaderboard`.
  - Interface: `get_course_effort_distribution(segment_id: int) -> List[Dict[str, Any]]` returns distinct efforts (`activity_id`, `start_time_utc`, `elapsed_duration_s`, `avg_hr`).
  - Interface: `search_matching_activities(activity_type: Optional[str], min_distance_mi: Optional[float], max_distance_mi: Optional[float], limit: int = 50) -> List[Dict[str, Any]]` returns newest-first matches.
  - Finding: `activities.activity_details_distance` has PK `(activity_id, distance_m)` with `elapsed_duration_ms`, `heartrate_bpm`, `elevation_m`, `elevation_m_smooth`, `cadence_spm`, `stride_length_cm`, `ground_contact_time_ms`.
  - Finding: `food.diary_entries` is indexed on `ix_diary_day(logged_at, entry_id)` and stores `kcal` and `caffeine_mg`.
  - Finding: `vw_segment_leaderboard` already contains all 5 Leaders metric groups (47 columns including `cycle_name`, ranks, HR, VO2 max, resting HR, body comp, load, sleep, form, temp, altitude acclimation).
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/queries.py
- **Status:** complete

### T03 Hook comparison cache build into activity post-processing
- **Surface:** backend
- **Skill:** python
- **Points:** 2
- **Depends-on:** T02
- **Traces-to:** AC-13
- **Anchors:**
  - `modify`: `backend/pifitness/activities/smoothing.py` `activity_post_processing_steps`
  - `planned` <- T02 `backend/pifitness/activities/queries.py` `compute_and_store_activity_cache(activity_id: int) -> None`
- **Detail:** Append a `'build_report_cache'` sub-step inside `activity_post_processing_steps` after segment matching and before queue deletion so every processed or reprocessed activity refreshes its mile splits, downsampled series, and nutrition snapshot. Emit the same `(step_id, None, None)` start marker and `(step_id, ms, error)` terminal tuple as existing sub-steps.
  - Finding: `activity_post_processing_steps` (lines 297–428) halts on the first sub-step error and only deletes `activities.activity_processing_queue` on full success.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/smoothing.py
- **Status:** complete

### T04 Extend ActivityReport Pydantic schemas
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-1, AC-4, AC-5, AC-8, AC-9, AC-11, AC-12, AC-13
- **Anchors:**
  - `modify`: `backend/pifitness/activities/schemas.py` `ActivityReport`
- **Detail:** Add additive Pydantic models for the unified comparison payload and extend `ActivityReport` with optional/defaulted fields so existing fields remain intact. Include `ActivityMetricSnapshot`, `ActivityNutritionSnapshot`, `ActivityBaseline`, `ActivityAlignedSeriesPoint`, `ActivityMileSplit`, `ActivityEffortPoint`, and `ActivitySearchMatch`.
  - Interface: `ActivityReport` gains `is_first_attempt: bool`, `has_gps: bool`, `metrics: Optional[ActivityMetricSnapshot]`, `baselines: Dict[str, Optional[ActivityBaseline]]`, `aligned_series: List[ActivityAlignedSeriesPoint]`, `effort_distribution: List[ActivityEffortPoint]`, `mile_splits: List[ActivityMileSplit]`, `nutrition: Optional[ActivityNutritionSnapshot]`, and `comparable_history: List[ActivityMetricSnapshot]`.
  - Finding: `backend/pifitness/activities/schemas.py` holds `ActivityReport` at line 205 and mirrors `frontend/pifitness/src/lib/types/activity-report.ts`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/schemas.py
- **Status:** complete

### T05 Wire unified report payload and activity search endpoint
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 3
- **Depends-on:** T02, T04
- **Traces-to:** AC-3, AC-11, AC-13, AC-15, AC-16
- **Anchors:**
  - `modify`: `backend/pifitness/activities/router.py` `get_activity_report`
  - `planned` <- T02 `backend/pifitness/activities/queries.py` `get_activity_mile_splits(activity_id: int) -> List[Dict[str, Any]]`
  - `planned` <- T04 `backend/pifitness/activities/schemas.py` `ActivityReport`
- **Detail:** Extend `GET /api/activities/report` to return the full single-request comparison payload (current metrics, `prior`/`best_cycle`/`best_365`/`all_time` baselines with aligned HR series, comparable history, effort distribution, mile splits, nutrition, `is_first_attempt`, `has_gps`), falling back gracefully when cache rows are missing. Add `GET /api/activities/search` accepting `activity_type`, `min_distance_mi`, and `max_distance_mi` and returning `List[ActivitySearchMatch]`.
  - Interface: `GET /api/activities/search?activity_type=&min_distance_mi=&max_distance_mi=` returns newest-first `ActivitySearchMatch[]`.
  - Finding: `vw_report_segment_efforts` uses `reference - current` delta sign (positive = faster); convert or expose raw times clearly so the UI uses `this run - baseline` (negative = faster).
  - Finding: Check `training_load_pct` and `altitude_acclimation_m` values; emit `None` when genuinely missing/unpopulated so the UI displays `–` instead of stuck placeholders.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/router.py
- **Status:** complete

### T06 Update TypeScript contracts and API client
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T05
- **Traces-to:** AC-3, AC-4, AC-5, AC-9, AC-12, AC-13
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/types/activity-report.ts` `ActivityReport`
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `API`
- **Detail:** Mirror the extended `ActivityReport` backend schema in `activity-report.ts`, including `BaselineKey` (`'prior' | 'best_cycle' | 'best_365' | 'all_time'`), `ActivityMetricSnapshot`, `ActivityNutritionSnapshot`, `ActivityBaseline`, `ActivityAlignedSeriesPoint`, `ActivityMileSplit`, `ActivityEffortPoint`, and `ActivitySearchMatch`. Add `API.activities.searchMatchingActivities` to `api-client.ts`.
  - Finding: `API.activities.getReport` is at line 670 of `frontend/pifitness/src/lib/api-client.ts`.
  - Finding: Use `All-time` (not `Best ever`) for the all-time baseline label per OQ-5.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T07 Create pure chart-scaling and comparison-metrics modules
- **Surface:** frontend
- **Skill:** typescript
- **Points:** 3
- **Depends-on:** none
- **Traces-to:** AC-6, AC-7, AC-10, AC-14, AC-15
- **Anchors:**
  - `create`: `frontend/pifitness/src/lib/chart-scaling.ts`
  - `create`: `frontend/pifitness/src/lib/comparison-metrics.ts`
  - `pattern`: `frontend/pifitness/src/lib/report-format.ts` `formatCardDelta`
- **Detail:** Create two pure, dependency-free TypeScript modules mirroring `report-format.ts`. `chart-scaling.ts` implements `niceNum`, `niceTicks`, `niceDomain`, `robustRange`, `divergingCap`, and `tukeyFences` with empty/single-point/identical/null/outlier guards. `comparison-metrics.ts` holds the 6-group metric catalog (including Nutrition), neutral bands, direction coloring (`#6cb2ff` better, `#ff9f5a` worse, `#c5d0e2` neutral), true-minus `−` formatting, `–` missing / `n/a` unrecorded handling, Speed %, Efficiency Factor (EF), Efficiency %, summary sentence, and `1.4826 * MAD` scorecard normalization with `%` fallback below 8 comparable runs.
  - Interface: `niceTicks(domain: [number, number], targetCount?: number): number[]` and `divergingCap(absValues: number[], opts?: { minCap?: number; maxCap?: number }): number` plus `niceNum`, `niceDomain`, `robustRange`, `tukeyFences`.
  - Interface: `computeDerivedComparison(current: ActivityMetricSnapshot, baseline: ActivityMetricSnapshot | null)` returns `{ speedPct, efCurrent, efBaseline, efficiencyPct, summarySentence }`.
  - Interface: `buildScorecardRows(current: ActivityMetricSnapshot, baseline: ActivityMetricSnapshot, history: ActivityMetricSnapshot[])` returns normalized diverging bar specs with clamp overflow flags and native delta labels.
  - Finding: Never use green/red for good/bad; use `#6cb2ff` (better), `#ff9f5a` (worse), gray (neutral/unchanged).
  - Finding: No new unit test files per OQ-6 (Vitest currently fails to start).
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T08 Build RankMedal, ActivityHeader, and FindMatchingModal components
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T06, T07
- **Traces-to:** AC-2, AC-3, AC-10
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/RankMedal.tsx`
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/ActivityHeader.tsx`
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/FindMatchingModal.tsx`
- **Detail:** Create `RankMedal` (gold/silver/bronze SVG medals for ranks 1–3, plain rank text for 4+, matching `Rank medals.png`), `ActivityHeader` (course/activity title, date/time, search/prev/next/refresh ≥44px buttons, and 3 verdict pills: Δ Prior, Δ All-time, course rank with medal), and `FindMatchingModal` (Type chips: Running, Trail running, Hiking, Walking, Other; Min/Max distance mi inputs defaulting to `±0.5 mi` around current run; newest-first match list calling `onSelectActivity`).
  - Interface: `RankMedal({ rank, total, variant }: { rank: number | null; total: number; variant?: 'pill' | 'row' }): JSX.Element`.
  - Interface: `ActivityHeader({ report, loading, postprocessing, onPrev, onNext, onRefresh, onOpenSearch }: ActivityHeaderProps): JSX.Element`.
  - Interface: `FindMatchingModal({ open, initialType, initialDistanceMi, onClose, onSelect }: FindMatchingModalProps): JSX.Element | null`.
  - Finding: Hide Δ verdict pills when `is_first_attempt` is true; show `"First attempt"` pill instead.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T09 Build Hero, BaselineChips, SFE, Scorecard, and Segments cards
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T06, T07, T08
- **Traces-to:** AC-4, AC-5, AC-6, AC-7, AC-8, AC-10, AC-15
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx`
  - `planned` <- T07 `frontend/pifitness/src/lib/chart-scaling.ts` `divergingCap(absValues: number[], opts?: { minCap?: number; maxCap?: number }): number`
  - `planned` <- T08 `frontend/pifitness/src/app/activities/recent-activity/components/RankMedal.tsx` `RankMedal({ rank, total, variant }: { rank: number | null; total: number; variant?: 'pill' | 'row' }): JSX.Element`
- **Detail:** Create `ComparisonCards.tsx` exporting `HeroCard` (route map thumbnail left when GPS exists, 2×2 tiles for Time, Pace/mi, Avg HR, **Elevation gain** each with P and B deltas), `BaselineChips` (`Prior`, `Best cycle`, `Best 365`, `All-time`; default `All-time`), `SpeedFitnessEfficiencyCard` (0–100% tracks, VO2 max & resting HR deltas, EF caption, summary sentence), `ScorecardCard` (7 centered diverging bars with overflow chevrons and native value/delta labels), and `SegmentsCard` (whole-course summary + sub-segments with `RankMedal`, shared-scale Δ Prior bar switching to diverging if any segment lost time, Δ Prior, Δ All-time, tap to open embedded leaderboard).
  - Interface: `HeroCard({ report, onMapError? })`, `BaselineChips({ value, onChange, available })`, `SpeedFitnessEfficiencyCard({ current, baseline, baselineLabel })`, `ScorecardCard({ current, baseline, baselineLabel, history })`, `SegmentsCard({ course, segments, onSelectSegment })`.
  - Finding: Per OQ-4 and OQ-5, 4th hero tile is Elevation gain (not VO2 max) and all-time label is `All-time` (not `Best ever`).
  - Finding: Reuse `CoursePathChart` from `./ActivityReportCharts.tsx` inside `HeroCard` when GPS path exists.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T10 Build Overlay Chart, Effort Distribution, All Metrics, and Mile Splits
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T06, T07
- **Traces-to:** AC-9, AC-11, AC-12, AC-13, AC-14, AC-15, AC-16
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/ActivityOverlayChart.tsx`
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/EffortDistributionChart.tsx`
  - `create`: `frontend/pifitness/src/app/activities/recent-activity/components/MetricAndSplitTables.tsx`
- **Detail:** Create `ActivityOverlayChart` (distance-aligned mi X-axis, 15 s rolling median HR `#ff7a7a`, faint dashed baseline HR overlay, elevation fill `#32415e` in bottom third with min-max label, median/max lines, nice ticks; hidden if no distance records), `EffortDistributionChart` (1-minute bucketed stacked blocks of distinct efforts, fastest effort lowest, only displayed activity colored, tappable block showing date, time, and HR), and `MetricAndSplitTables` (6 real HTML `<table scope>` groups including Nutrition: Caffeine 2 h, Calories 2 h, Calories 12 h; plus Mile splits table highlighting fastest and slowest miles with Avg row, Δ Prior, Δ All-time).
  - Interface: `ActivityOverlayChart({ currentSeries, baselineSeries, baselineLabel, distanceMi, hrMedian, hrMax })`.
  - Interface: `EffortDistributionChart({ efforts, currentActivityId })`.
  - Interface: `MetricAndSplitTables({ report })`.
  - Finding: Per OQ-4, Effort distribution is a 1-minute-bucketed stacked bar chart (not a scatter) and Nutrition group is included in All metrics.
  - Finding: Show `–` for null, `n/a` for unrecorded sensors, never zero-fill or render broken charts.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T11 Assemble unified Recent Activity page and align shared Leaderboard components
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T08, T09, T10
- **Traces-to:** AC-1, AC-5, AC-8, AC-15, AC-16
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/activities/recent-activity/page.tsx` `RecentActivityPage`
  - `modify`: `frontend/pifitness/src/app/activities/leaderboards/components/LeaderboardTable.tsx` `LeaderboardTable`
  - `planned` <- T09 `frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx` `HeroCard({ report, onMapError? })`
- **Detail:** Replace `/activities/recent-activity` in place with the unified scrolling Layout C screen (`#0f1729` background, `#1c2740` cards, `#2c3a55` border, 14 px radius, loading skeletons, first-attempt hides Δ UI, no-GPS hides map/segments/overlay, embedded `LeaderboardTable` on segment tap, Activity ID footer). Update `LeaderboardTable.tsx` to adopt the unified color/delta aesthetic (blue better, orange worse, gray neutral for unchanged values, no duplicate Gap, explicit rank labels) where shared with Recent Activity, per OQ-3.
  - Finding: Keep bottom navigation and all other routes untouched; keep `LeaderboardTable` working in both `embedded` and standalone `/activities/leaderboards` modes.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
