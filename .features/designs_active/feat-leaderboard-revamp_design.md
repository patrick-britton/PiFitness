---
feature-id: feat-leaderboard-revamp
title: leaderboard revamp
category: Enhancement
status: in-progress
created: 2026-12-22
last-updated: 2026-12-22
surfaces: page:/activities/leaderboards, page:/activities/recent-activity, endpoint:GET /api/activities/leaderboard/segments, endpoint:GET /api/activities/leaderboard/{segment_id}, endpoint:GET /api/activities/report, view:health.vw_heart_rates, view:activities.vw_activity_training_status, view:activities.vw_segment_leaderboard
points: 13
request: .features/descriptions/feat-leaderboard-revamp.md
---

# Design: leaderboard revamp

## Resume Here
**progress:** 8/8 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `page:/activities/leaderboards` (`frontend/pifitness/src/app/activities/leaderboards/page.tsx`): `LeaderboardsPage` renders the filter panel (`ToggleGroup`, `MinDistanceStepper`), sortable table with `ProgressBar` rows, and focus view (`LeaderboardTable`). Pattern: `frontend/pifitness/src/app/activities/recent-activity/page.tsx` and reference wireframe `.features/design_reference/sample_segment_selection.png`.
- `page:/activities/recent-activity` (`frontend/pifitness/src/app/activities/recent-activity/page.tsx`): `RecentActivityPage` composes `ActivityHeader`, `HeroCard`, `SegmentsCard`, `BaselineChips`, `SpeedFitnessEfficiencyCard`, `ScorecardCard`, `EffortDistributionChart`, `MetricAndSplitTables` (`showMetricTables` defaults to `false`). Reused for segment drill-in (B9).
- `frontend/pifitness/src/app/activities/recent-activity/components/MetricAndSplitTables.tsx`: renders mile splits table unconditionally when `currentSplits.length > 0`; needs gating when distance `< 1 mi` for segment view.
- `frontend/pifitness/src/app/components/Layout.tsx`: portrait shell already applies `pb-20` on `<main>` above the fixed bottom `NavBar` (`pb-[env(safe-area-inset-bottom)]`); gotcha: verify last row clears both bar and safe area on 360x740 and 448x875.
- `endpoint:GET /api/activities/leaderboard/segments` (`backend/pifitness/activities/router.py:1192-1242`, `backend/pifitness/activities/queries.py:350-403`): `get_leaderboard_segments(name, kind, min_distance, activity_type)` reads `activities.vw_segments_effort_stats`, orders `is_course DESC, last_effort DESC NULLS LAST`.
- `endpoint:GET /api/activities/leaderboard/{segment_id}` (`backend/pifitness/activities/router.py:1246-1328`, `backend/pifitness/activities/queries.py:448-529`): `get_segment_leaderboard(segment_id)` reads `activities.vw_segment_leaderboard`.
- `endpoint:GET /api/activities/leaderboard/{segment_id}/report` (new): pattern `endpoint:GET /api/activities/report` (`backend/pifitness/activities/router.py:872-1146`), returns `ActivityReport`-compatible payload for the segment's latest effort with `prior` baseline defaulted.
- `view:health.vw_heart_rates` (DEV DB): computes 7-day rolling window (`r.hr_date > d.hr_date - '7 days'::interval AND r.hr_date <= d.hr_date`) on `health.heartrate_raw` for `hr_date > '2025-07-01'`, outputting `percentile_cont(0.1)` for `resting_hr_asleep` / `resting_hr_awake`.
- `view:activities.vw_activity_training_status` (DEV DB): bug at join `LEFT JOIN health.vw_heart_rates hr ON a.start_time_utc::date = (hr.hr_date - '1 day'::interval)` — exact equality to the *next* day's `hr_date` yields `NULL` whenever the next day has no HR row. Activity `#25475073883` is not present in `pifitness_dev` (0 rows).
- `view:activities.vw_segment_leaderboard`: derives from `activities.vw_activity_training_status`; fixing the resting HR join flows to both recent activity reports and segment leaderboards.
- `py:backend/pifitness/activities/queries.py::get_activity_course_path(activity_id)` (lines 273-300): uses `ST_SimplifyVW(activity_path::geometry, 0.0001)` (~11 m tolerance), which makes the `HeroCard` `CoursePathChart` outline look jagged.
- `component:frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx::HeroCard` (lines 174-290): renders `CoursePathChart` with `report.course_path`; currently non-interactive (not linked to the race view).
- Lineage graph note: `lineage.py` reported graph stale (`03bd9f7` -> `3fa26d6`).

### Principles Alignment
- `docs/UI_PRINCIPLES.md`: mobile-first portrait layout at 360x740 and 448x875, no horizontal scroll, dark theme tokens, bottom nav clearance.
- `docs/ARCHITECTURE.md`: thin FastAPI handlers delegating to `queries.py`, reuse existing `ActivityReport` contract and UI cards.
- `docs/DATABASE_PRINCIPLES.md`: additive view/table updates only; precompute or materialize expensive rolling HR aggregates off the request path.

### Approach
1. Replace the Leaderboards list in `page.tsx` across phone portrait, landscape, and desktop (adapted for wider screens) with a compact Search + `Filters` row, activity type pills, `Recent`/`Distance`/`Climb`/`Efforts` sort chips defaulting to `Recent` (newest `last_effort` first), collapsible `Filters` drawer holding `Kind` (default `course`), `Min Distance`, and `Reset`, and two-line tappable rows (name + short date on line 1; distance, green elevation gain in meters, efforts on line 2), clearing the bottom nav bar.
2. Replace the default `LeaderboardTable` drill-in with the Recent Activity report layout backed by `GET /api/activities/leaderboard/{segment_id}/report` (new, reusing existing report builders where possible), defaulting comparisons to `prior`, hiding `SegmentsCard`, hiding mile splits when distance `< 1 mi`, and linking the header course outline to the race view (latest attempt vs selected baseline). Lower `ST_SimplifyVW` tolerance in `get_activity_course_path` from `0.0001` to `0.00002`.
3. Fix `activities.vw_activity_training_status` to join the latest valid `hr_date <= a.start_time_utc::date` (keeping `health.vw_heart_rates` 7-day rolling percentile); materialize only if latency warrants it.

### Data and Migrations
- Update `activities.vw_activity_training_status` to carry forward the latest valid `health.vw_heart_rates` row (`hr_date <= a.start_time_utc::date`); check query latency for whether a materialized table is needed.

### API Changes
- Add `GET /api/activities/leaderboard/{segment_id}/report` (new, reusing existing report helpers where possible) returning the segment's latest-effort `ActivityReport` payload.

## Acceptance Criteria
- [ ] AC-1: Open `/activities/leaderboards` on phone portrait (360x740 and 448x875) -> each segment/course is a single two-line row with no horizontal scroll, progress bars are gone, and long names truncate with an ellipsis (covers B1, B4, B6)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-2: Inspect line 1 of rows for current-year and prior-year efforts -> name and last effort date appear on one line; date uses short form (`Dec 20`) and earlier years include the year (covers B2)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-3: Inspect line 2 across multiple rows -> distance, green elevation gain in meters (`↑ 310 m`), and effort count align consistently in the same positions on every row (covers B3)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-4: Tap anywhere on a segment/course row -> that segment's or course's leaderboard view opens (covers B5)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-5: View the filter area on phone portrait (and adapted on desktop/landscape) -> Search input and `Filters` button share one row with activity type pills directly below; `Kind` (defaulting to `Course`), `Min Distance`, and `Reset` live inside the collapsible `Filters` drawer (covers B7)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-6: Scroll to the bottom of the Leaderboards list on 360x740 and 448x875 -> the bottom navigation bar never covers the last row (covers B8)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-7: Select a segment/course (including one `< 1 mi` and one `>= 1 mi`) -> opens in the Recent Activity report layout with segment name and last attempt date at the top, comparisons defaulted to prior attempt, no segments container, mile splits hidden when `< 1 mi`, smoother course outline (`0.00002` tolerance), and tapping the header course outline opens the race view for the latest attempt vs the active baseline (covers B9)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-8: Open a report or leaderboard entry for a day with no direct resting HR row -> resting HR displays the most recent prior valid daily calculation instead of blank/none (covers B10)
  - auto: `C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/queries.py`
- [ ] AC-9: Load `/activities/leaderboards` and a drilled-in segment report -> pages respond quickly without running slow per-request heart-rate backfill (covers B11)
  - auto: `C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/router.py`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: We are revamping `/activities/leaderboards` on phones to use a compact Search + Filters row, activity type pills, and two-line tappable rows without progress bars or horizontal scrolling; drilling into a segment/course will reuse the Recent Activity report layout (defaulted to prior attempt, without the segments container or `< 1 mi` mile splits); and resting heart rate will be fixed to use daily data with carry-forward from the prior valid day so reports don't show missing values. Existing Recent Activity layout (aside from resting HR) and other activity modules stay unchanged. I am assuming scope is exactly B1 to B11. Is this right? Default: yes, this is right.
  - **Answer:** This is right. 
  - **Decision:** Confirmed scope is exactly B1 to B11 as restated.
  - **Rationale:** Agreed scope overrides the request if anything differs.
  - **Status:** resolved
  
- **OQ-2** Elevation gain unit and Filters drawer contents
  - **Question:** You said: "Keep it in meters." Still open: should Kind, Min Distance, and Reset move into a collapsible `Filters` drawer (keeping elevation gain in meters, e.g. `↑ 310 m`)? Default: yes, keep meters and put Kind, Min Distance, and Reset in the collapsible `Filters` drawer.
  - **Answer:** Min distance and reset moves into the collapsable drawer. Kind defaults to 'Course' and is also hidden in the filters drawer. 
  - **Decision:** Keep elevation gain in meters; move Min Distance, Reset, and Kind (defaulting to 'course') into the collapsible Filters drawer.
  - **Rationale:** Changes filter drawer UI (AC-5).
  - **Status:** resolved

- **OQ-3** Sort chips and default sort on phone
  - **Question:** The wireframe shows `Recent`, `Distance`, `Climb`, and `Efforts` sort chips below the count line. Should phone default to `Recent` (newest `last_effort` first) instead of the current server order (courses first, then `last_effort`)? Default: yes, default to `Recent` on phone.
  - **Answer:** All search results, whether phone or not, default to most recent matching segment first.
  - **Decision:** All viewports default to Recent (newest last_effort first); show Recent, Distance, Climb, and Efforts sort controls.
  - **Rationale:** Changes initial list ordering and adds the sort-chip row (AC-5).
  - **Status:** resolved

- **OQ-4** Desktop and landscape list layout
  - **Question:** Should desktop and landscape keep the existing sortable table with progress bars while only phone portrait switches to the two-line list? Default: yes, keep the existing table on desktop/landscape and apply the new two-line list on phone portrait only; apply the new drilled-in report view on all viewports.
  - **Answer:** No, apply these same (or similar but adapted for desktop) changes to desktop as well, to keep the user experience somewhat similar. 
  - **Decision:** Apply the new compact filter/list experience across phone portrait, landscape, and desktop (adapted for wider screens), plus the drilled-in report view on all viewports.
  - **Rationale:** Determines whether desktop table markup is replaced or kept.
  - **Status:** resolved

- **OQ-5** Resting heart rate definition and precomputation
  - **Question:** `health.vw_heart_rates` currently uses a 7-day rolling window (10th percentile asleep/awake), and `activities.vw_activity_training_status` joins `a.start_time_utc::date = hr.hr_date - '1 day'::interval` (causing NULLs when the next day has no row). Should we (A) keep the 7-day rolling percentile and fix the join to latest valid `hr_date <= activity_date` (carry-forward), or (B) change to single-day percentile with carry-forward, and materialize into a table updated during activity/overnight processing? Default: A (keep 7-day rolling percentile, fix carry-forward join to `hr_date <= a.start_time_utc::date`, and check whether a materialized table is needed for query latency).
  - **Answer:** Default is correct. 
  - **Decision:** Keep 7-day rolling percentile in health.vw_heart_rates, fix activities.vw_activity_training_status join to latest valid hr_date <= a.start_time_utc::date (carry-forward), and assess materializing if query latency warrants it.
  - **Rationale:** Changes the resting HR SQL calculation, numbers shown, and whether a migration/job is added (AC-8, AC-9).
  - **Status:** resolved

- **OQ-6** Drilled-in segment report endpoint and old comparison table
  - **Question:** You said: "Make it so that, when the user clicks the course outline in the header tiles, they are taken to the race page using the most recent attempt vs whatever is selected between prior, best in cycle, best 365, or all-time. Also, it seems like that course outline is a bit jagged, can we import more points to smooth out the course on the display?" Still open: confirm adding `GET /api/activities/leaderboard/{segment_id}/report` to power the drill-in report (replacing the default `LeaderboardTable`), with tapping the header course outline navigating to the existing race view for the latest attempt vs the active baseline. Default: yes, add `GET /api/activities/leaderboard/{segment_id}/report` and link the header course outline to the race view (removing `LeaderboardTable` from the default drill-in).
  - **Answer:** I don't understand the implication of adding that GET command. I expect you to reuse/replace where possible and appropriate and not to continue endlessly adding code to the repo if not necessary. If new is necessary, please add it.
  - **Decision:** Reuse existing report helpers where possible, add GET /api/activities/leaderboard/{segment_id}/report only where needed, replace the default LeaderboardTable drill-in with the Recent Activity report layout, and link the header course outline to the race view (latest attempt vs active baseline).
  - **Rationale:** Determines whether a new backend endpoint is added and whether `LeaderboardTable` remains wired on this page (AC-7).
  - **Status:** resolved

- **OQ-7** Course outline smoothing
  - **Question:** `get_activity_course_path` (`backend/pifitness/activities/queries.py:288-292`) currently runs `ST_SimplifyVW(activity_path::geometry, 0.0001)` (~11 m tolerance), which drops points and makes the outline jagged. Should we reduce the simplification tolerance (e.g. `0.00002`, ~2 m) for `course_path`? Default: yes, reduce `ST_SimplifyVW` tolerance from `0.0001` to `0.00002`.
  - **Answer:** Yes, reduce the tolerance.
  - **Decision:** Reduce ST_SimplifyVW tolerance in get_activity_course_path from 0.0001 to 0.00002.
  - **Rationale:** Changes geometry resolution and payload size for `HeroCard` course outlines (AC-7).
  - **Status:** resolved

## Task Plan

### T01 Fix resting HR carry-forward join in training status view
- **Surface:** database
- **Skill:** postgres
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-8, AC-9
- **Anchors:**
  - `create`: `deploy/migrations/20261222000000_fix_resting_hr_carry_forward.sql`
  - `pattern`: `deploy/migrations/20261221000000_create_activity_comparison_cache.sql`
- **Detail:** Update `activities.vw_activity_training_status` in an additive SQL migration to replace the exact next-day resting HR join with a `LEFT JOIN LATERAL` selecting the latest valid `health.vw_heart_rates` row on or before the activity date. Keep `health.vw_heart_rates` 7-day rolling percentile unchanged and include a SQL `COMMENT` on the updated view. Verify migration execution against local DEV DB (`pifitness_dev`) and check query latency to note whether materializing is needed.
  - `Finding:` Current view bug is `LEFT JOIN health.vw_heart_rates hr ON a.start_time_utc::date = (hr.hr_date - '1 day'::interval)`, yielding `NULL` when the next day has no HR row.
  - `Finding:` `activities.vw_segment_leaderboard` derives from `activities.vw_activity_training_status`, so fixing this join flows to both recent activity reports and segment leaderboards.
  - `Finding:` Activity `#25475073883` is not present in `pifitness_dev` (0 rows).
  - `Finding:` Migrations live under `deploy/migrations/` named `YYYYMMDDHHMMSS_<desc>.sql`.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/queries.py
- **Status:** complete

### T02 Lower course path simplification tolerance
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 1
- **Depends-on:** none
- **Traces-to:** AC-7
- **Anchors:**
  - `modify`: `backend/pifitness/activities/queries.py` `get_activity_course_path`
- **Detail:** Lower the `ST_SimplifyVW` tolerance in `get_activity_course_path` from `0.0001` to `0.00002` so course outlines render smoothly in `HeroCard`. Do not change the function signature or return shape.
  - `Finding:` `get_activity_course_path(activity_id)` is at `backend/pifitness/activities/queries.py:273-300` and passes `0.0001` (~11 m tolerance) to `ST_SimplifyVW`.
  - `Finding:` Reducing to `0.00002` (~2 m tolerance) matches resolved OQ-7.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/queries.py
- **Status:** complete

### T03 Add segment report endpoint reusing report builders
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T01, T02
- **Traces-to:** AC-7, AC-9
- **Anchors:**
  - `modify`: `backend/pifitness/activities/queries.py` `get_segment_leaderboard`
  - `modify`: `backend/pifitness/activities/router.py` `get_activity_report`
- **Detail:** Add `GET /api/activities/leaderboard/{segment_id}/report` returning an `ActivityReport`-compatible payload for the segment's latest effort, reusing the existing report assembly helpers extracted from `get_activity_report` instead of duplicating logic. Include the latest effort's `activity_id` plus baseline activity/window ids so the frontend can launch the existing race view for the active baseline.
  - `Interface:` `GET /api/activities/leaderboard/{segment_id}/report` returns JSON matching `ActivityReport` (with optional segment effort metadata for race replay).
  - `Finding:` `get_activity_report` is at `backend/pifitness/activities/router.py:872-1146` and already builds `header`, `nav`, `course_path`, `baselines`, `metrics`, `mile_splits`, and `effort_distribution`.
  - `Finding:` `get_segment_leaderboard` is at `backend/pifitness/activities/queries.py:448-529` and reads `activities.vw_segment_leaderboard` ordered by `all_time_rank`.
  - `Finding:` `post_leaderboard_visuals` (`router.py:1386-1423`) accepts `LeaderboardVisualsRequest` with `(segment_id, efforts)` for race replay.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/activities/router.py
- **Status:** complete

### T04 Add segment report API client method and hide splits under 1 mile
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T03
- **Traces-to:** AC-7
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `getLeaderboard`
  - `modify`: `frontend/pifitness/src/app/activities/recent-activity/components/MetricAndSplitTables.tsx` `MetricAndSplitTables`
- **Detail:** Add `API.activities.getSegmentReport` next to `getLeaderboard` calling `GET /api/activities/leaderboard/{segmentId}/report`. Add an optional `hideSplitsUnderOneMile?: boolean` prop to `MetricAndSplitTables` that omits the mile splits card when `report.header.distance_mi < 1` so Recent Activity behavior stays unchanged by default.
  - `Interface:` `API.activities.getSegmentReport(segmentId: number): Promise<ActivityReport>` fetches `/api/activities/leaderboard/${segmentId}/report`.
  - `Finding:` `getLeaderboard` is at `frontend/pifitness/src/lib/api-client.ts:707`.
  - `Finding:` `MetricAndSplitTables` (`MetricAndSplitTables.tsx:91-376`) currently renders the mile splits section unconditionally whenever `currentSplits.length > 0`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T05 Make HeroCard course outline clickable for race view
- **Surface:** frontend
- **Skill:** react
- **Points:** 1
- **Depends-on:** none
- **Traces-to:** AC-7
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx` `HeroCard`
- **Detail:** Add an optional `onCourseOutlineClick?: () => void` prop to `HeroCard` so tapping the `CoursePathChart` area invokes the callback. Render it as a keyboard-accessible button only when the callback is supplied so the Recent Activity page remains unchanged.
  - `Interface:` `HeroCard` accepts optional prop `onCourseOutlineClick?: () => void`.
  - `Finding:` `HeroCard` is at `frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx:174-290` and renders `CoursePathChart` inside the left grid column when `hasGps` is true.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T06 Revamp Leaderboards filters, sort chips, and two-line rows
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-1, AC-2, AC-3, AC-4, AC-5, AC-6
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/activities/leaderboards/page.tsx` `LeaderboardsPage`
  - `read`: `frontend/pifitness/src/app/components/Layout.tsx`
- **Detail:** Update `LeaderboardsPage` across phone portrait, landscape, and desktop (adapted for wider screens) to render Search + `Filters` button on one row, activity type pills directly below, a collapsible `Filters` drawer holding `Kind` (default `'course'`), `Min Distance`, and `Reset`, and `Recent`/`Distance`/`Climb`/`Efforts` sort chips defaulting to `Recent` (newest `last_effort` first). Replace progress-bar table rows with single tappable two-line rows (line 1: ellipsis-truncated name + short single-line date `Dec 20` or with year for earlier years; line 2: aligned distance, green elevation gain in meters `↑ 310 m`, and effort count) with no horizontal scroll and bottom padding clearing the portrait `NavBar`.
  - `Finding:` `DEFAULT_QUERY` in `page.tsx:31-36` currently sets `kind: null`; change default to `'course'` per resolved OQ-2.
  - `Finding:` `formatDate` in `page.tsx:70-76` always outputs `d MMM yyyy`; change to short `Dec 20` for current year and include year for earlier years.
  - `Finding:` `Layout.tsx:88` applies `pb-20` on `<main>` above the fixed bottom `NavBar`; verify the last row clears the nav bar and safe area on 360x740 and 448x875.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T07 Create SegmentReportView reusing Recent Activity report cards
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T03, T04, T05
- **Traces-to:** AC-7
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/activities/leaderboards/components/SegmentReportView.tsx`
  - `planned` <- T04 `frontend/pifitness/src/lib/api-client.ts` `getSegmentReport(segmentId: number): Promise<ActivityReport>`
  - `planned` <- T05 `frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx` `HeroCard`
- **Detail:** Create `SegmentReportView` displaying the segment name and last attempt date header, `HeroCard` (linked to the existing `LeaderboardVisuals` race replay comparing latest attempt vs active baseline when clicked), `BaselineChips` defaulted to `prior`, `SpeedFitnessEfficiencyCard`, `ScorecardCard`, `EffortDistributionChart`, and `MetricAndSplitTables` with `hideSplitsUnderOneMile`. Omit `SegmentsCard` and support toggling back from the race view to the report view.
  - `Interface:` `SegmentReportView(props: { segmentId: number; segmentName: string; onClose: () => void }): React.JSX.Element` renders the drilled-in segment report and embedded race launcher.
  - `Finding:` `RecentActivityPage` (`frontend/pifitness/src/app/activities/recent-activity/page.tsx:140-479`) defines the card order and `BASELINE_FALLBACK_ORDER` starting with `'prior'`.
  - `Finding:` `LeaderboardVisuals` (`frontend/pifitness/src/app/activities/leaderboards/components/LeaderboardVisuals.tsx:234-753`) renders the race view from `{ visuals: SegmentVisuals }`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T08 Wire SegmentReportView as Leaderboards drill-in
- **Surface:** frontend
- **Skill:** react
- **Points:** 1
- **Depends-on:** T06, T07
- **Traces-to:** AC-4, AC-7
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/activities/leaderboards/page.tsx` `LeaderboardsPage`
  - `planned` <- T07 `frontend/pifitness/src/app/activities/leaderboards/components/SegmentReportView.tsx` `SegmentReportView`
- **Detail:** Replace the `LeaderboardTable` rendered in `LeaderboardsPage` focus mode with `SegmentReportView`, passing `segmentId`, `segmentName`, and `clearSelectedSegment` as `onClose`.
  - `Finding:` Focus mode render is at `frontend/pifitness/src/app/activities/leaderboards/page.tsx:561-578`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
