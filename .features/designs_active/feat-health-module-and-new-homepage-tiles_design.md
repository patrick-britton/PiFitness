---
feature-id: feat-health-module-and-new-homepage-tiles
title: Health Module and new homepage tiles
category: New Capability
status: in-progress
created: 2027-01-01
last-updated: 2027-01-01
surfaces: page:/health, page:/, table:health.photo_metadata, table:health.body_dimensions, table:health.weight_target, table:health.body_composition_raw, table:activities.training_cycle_dates, frontend/pifitness/src/app/components/home/tileRegistry.tsx, backend/pifitness/health/router.py, backend/pifitness/health/queries.py, backend/pifitness/core/files.py
points: 15
request: .features/descriptions/feat-health-module-and-new-homepage-tiles.md
---

# Design: Health Module and new homepage tiles

## Resume Here
**progress:** 7/7 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `page:/health` — `frontend/pifitness/src/app/health/page.tsx` (`HealthPage`): placeholder page using `useUIStore` (`MODULE_SUB_PAGES.health` in `frontend/pifitness/src/stores/uiStore.ts`: `charting`, `photo-intake`, `dimension-intake`, `weight-targets`) and `useViewportStore`.
- `page:/` — `frontend/pifitness/src/app/page.tsx` (`HomePage`): renders `getVisibleHomeTiles` from `frontend/pifitness/src/app/components/home/tileRegistry.tsx` (`HOME_TILES`).
- Nearest tile pattern — `frontend/pifitness/src/app/components/home/CalorieDeficitTile.tsx` (`CalorieDeficitTile`), hook pattern `frontend/pifitness/src/hooks/useHome.ts` (`useCalorieDeficit`), contract `frontend/pifitness/src/lib/types/home-contract.ts` (`HomeTileDefinition`). Uses `chart.js` + `react-chartjs-2` (`Line`) and modal dialog on click.
- `table:health.photo_metadata` — PK `captured_at_utc timestamptz`; columns `photo_type text`, `file_name text`. Existing writer: `backend/pifitness/health/queries.py::add_photo_metadata(photo_type: str, file_name: str)`. Sample photo `PXL_20270101_193824904.RAW-01.MP.COVER.jpg` is JPEG 2736x3648 (5.7 MB) with EXIF (`Make`, `Model`, `Software`, `Orientation`, `DateTime`, `ExifOffset`, `GPSInfo`). No downstream consumers.
- `py:backend/pifitness/core/files.py::body_photo_path` — returns `<LOCAL_STORAGE_PATH>/body_photos` (creating it if needed).
- `table:health.body_dimensions` — PK `captured_at_utc timestamptz`; columns `butt_cm`, `waist_cm`, `stomach_cm`, `chest_cm`, `neck_cm` (all `numeric(4,1)` in cm). Existing writer: `backend/pifitness/health/queries.py::add_body_dimensions(butt_cm, waist_cm, stomach_cm, chest_cm, neck_cm)`. No downstream consumers.
- `table:health.weight_target` — PK `ts_utc timestamptz`; column `weight_total_g integer`. Existing writer/reader: `backend/pifitness/health/queries.py::add_weight_target(date: str, weight_lb: float)` and `get_weight_targets()`; existing endpoint `GET /api/health/weight-targets` (`backend/pifitness/health/router.py`).
- `table:health.body_composition_raw` — PK `ts_utc timestamptz`; column `weight_total_g integer` (plus `weight_bone_g`, `weight_muscle_g`, `fat_pct`, `water_pct`, `body_mass_index`). Populated by `staging.body_composition_flatten`. Feeds `activities.vw_activity_weights`, `activities.vw_pr_hunter`, `health.vw_body_comp_interpolation_precalc`, and `_compute_base_rate`.
- `table:activities.training_cycle_dates` — PK `cycle_start_utc timestamptz`; column `cycle_name text`. No existing writer. Feeds `activities.vw_segments_details_ranked` -> `activities.vw_segment_leaderboard` -> `activities.vw_activity_summary` & `activities.vw_pr_hunter` (leaderboards & reports).

### Principles Alignment
- Backend: `docs/ARCHITECTURE.md`. Frontend: `docs/UI_PRINCIPLES.md`. Database: `docs/DATABASE_PRINCIPLES.md`.

### Approach
- Backend (`backend/pifitness/health/queries.py`, `router.py`, `schemas.py`): add endpoints for independent photo upload (saving to `body_photo_path()` with `front_`/`side_` + timestamp + preserved extension, extracting EXIF/image metadata into `metadata_json` excluding raw binary and GPS, calling `add_photo_metadata`), body dimension intake (storing cm directly into `butt_cm`, `waist_cm`, `stomach_cm`, `chest_cm`), training cycle insert (`activities.training_cycle_dates` with optional name defaulting to `Cycle YYYY-MM-DD`), weight target upsert (step-function effective periods by `ts_utc`, storing `target_date`), and weight summary/chart data (latest weight lb, 7d delta, 7d sparkline series, 30d history, local calendar day streak, step-function target line, and target-independent projection from recorded weights + BMR/calorie estimates via `_compute_base_rate` capped at 1 lb/day and floored at 170 lb).
- Frontend Health module (`frontend/pifitness/src/app/health/page.tsx`): replace placeholder body with two tabs: `Intake` (default, combined photo + cm dimension intake) and `Targets & Cycles` (training cycle start date + optional name + weight target/date).
- Frontend Home tile (`WeightTile.tsx` (new), `tileRegistry.tsx`, `useHome.ts`, `home-contract.ts`): register a full-span weight tile at `order: 35` modeled on `CalorieDeficitTile` with 7d sparkline, delta, streak indicator, and click-to-open 30d + projection Chart.js modal.

### Data and Migrations
- Additive migration: `ALTER TABLE health.weight_target ADD COLUMN IF NOT EXISTS target_date date;`
- Additive migration: `ALTER TABLE health.photo_metadata ADD COLUMN IF NOT EXISTS metadata_json jsonb;`
- `health.body_dimensions` and `activities.training_cycle_dates`: unchanged.

### API Changes
- `POST /api/health/photos` (new): multipart single-photo upload (`photo_type` = `front`|`side`, file).
- `POST /api/health/dimensions` (new): submit Butt, Waist, Belly (`stomach_cm`), Chest in cm.
- `POST /api/health/weight-targets` (new): submit target weight (lbs) and attainment date.
- `POST /api/health/training-cycles` (new): submit new training cycle start date and optional cycle name.
- `GET /api/health/weight-summary` (new): latest weight, 7d delta, 7d sparkline, 30d history, streak, target series, and projection.

## Acceptance Criteria
- [ ] AC-1: Navigate to `/health` -> Default `Intake` tab renders photo intake controls directly above the body dimension form (with `Targets & Cycles` as a second tab) at 360x740 and 448x875 with no horizontal overflow (covers B1)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-2: On `/health`, upload a front and/or side photo independently and submit -> File(s) are saved in `<LOCAL_STORAGE_PATH>/body_photos/` renamed as `front_<timestamp>.<ext>` / `side_<timestamp>.<ext>` (extension preserved), scraped photo metadata (`metadata_json`, excluding raw binary/GPS) and row(s) are recorded in `health.photo_metadata`, and confirmation is shown (covers B2)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/router.py`
- [ ] AC-3: On `/health` below the photo intake controls, enter Butt, Waist, Belly, and Chest values in centimeters and submit -> Values are saved directly to `health.body_dimensions` (`butt_cm`, `waist_cm`, `stomach_cm`, `chest_cm`) without conversion and confirmation is shown (covers B3)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/queries.py`
- [ ] AC-4: Navigate to `/` -> Full-span Weight tile below `CalorieDeficitTile` shows most recent weight in lbs, delta vs 7 days ago, and a 7-day trend sparkline at 360x740 and 448x875 (covers B4)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-5: On `/`, view the Weight tile and click it -> Tile shows consecutive local-calendar-day weigh-in streak; clicking opens a chart with last 30 days of weight, step-function target reference line(s) active from each `ts_utc` until the next `ts_utc`, always-shown target-independent projection derived from recorded weights and BMR/calorie estimates (capped at 1 lb/day, floored at 170 lb), and y-axis buffered ±5 lb around min/max of in-range weights and target (covers B5)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-6: On `/health` (`Targets & Cycles` tab), submit a new training cycle start date (with optional cycle name defaulting to `Cycle YYYY-MM-DD`), target weight (lbs), and target attainment date -> Training cycle is inserted into `activities.training_cycle_dates` without breaking leaderboard views, weight target and `target_date` are saved to `health.weight_target`, and confirmation is shown (covers B6)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/router.py`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: we are rebuilding the `/health` module to combine front/side body photo upload, 4 body dimension inputs (in mm), and a form to add a new training cycle start date plus target weight/date, and adding a Weight tile on `/` with current weight, 7-day delta, 7-day sparkline, weigh-in streak, and a click-to-open 30-day + projection chart. Existing leaderboard views, other homepage tiles, and Garmin ingestion stay the same. I am assuming scope is exactly B1 to B6 and no UI changes outside `/health` and `/`. Is this right? Default: yes, this is right.
  - **Answer:** yes, this is right.
  - **Decision:** Confirmed scope is B1 to B6 (no UI changes outside `/health` and `/`, leaving leaderboards, other tiles, and Garmin ingestion unchanged), with details refined in OQ-2 through OQ-6.
  - **Rationale:** Defines the agreed scope for the entire design; overrides the request where they differ.
  - **Status:** resolved

- **OQ-2** Body dimensions storage unit and columns
  - **Question:** `health.body_dimensions` currently stores `butt_cm`, `waist_cm`, `stomach_cm`, `chest_cm`, `neck_cm` (`numeric(4,1)` in cm). Should we convert the submitted mm inputs to cm (mm ÷ 10) and write into the existing columns (`stomach_cm` for Belly, leaving `neck_cm` null/omitted), or migrate/add `*_mm` columns? Default: convert mm ÷ 10 into the existing `*_cm` columns (`stomach_cm` for Belly, `neck_cm` omitted/null).
  - **Answer:** I was wrong about mm -- values are actually centimeters that I will be recording, so no need for conversions.
  - **Decision:** Store submitted centimeter values directly in existing `health.body_dimensions` columns (`butt_cm`, `waist_cm`, `stomach_cm` for Belly, `chest_cm`; `neck_cm` omitted/null) with no conversion and no migration.
  - **Rationale:** Determines whether a database migration is needed and how AC-3 verifies stored values.
  - **Status:** resolved

- **OQ-3** Training cycle name field
  - **Question:** `activities.training_cycle_dates` requires `cycle_start_utc` and has `cycle_name text`, which feeds leaderboard views (`vw_segments_details_ranked` -> `vw_segment_leaderboard`). Should the B6 form include an optional Cycle Name input (defaulting to `Cycle YYYY-MM-DD` when blank), or omit the field entirely and always auto-generate `Cycle YYYY-MM-DD`? Default: include an optional Cycle Name input defaulting to `Cycle YYYY-MM-DD`.
  - **Answer:** Yes, include cycle name input field with suggested default.
  - **Decision:** Include an optional Cycle Name input defaulting to `Cycle YYYY-MM-DD`, stored in existing `activities.training_cycle_dates` unchanged.
  - **Rationale:** Changes the B6 form UI, request schema, and what appears in leaderboard cycle labels.
  - **Status:** resolved

- **OQ-4** Weight target selection and projection edge cases
  - **Question:** You said: "Every time a new target is entered, that ts_utc represents the last moment an old weight target is being tracked -- you can presume a target is in effect regardless of the attainment date -- so if the target is charted, the reference line would begin from ts_utc and extend indefinitely until the subsequent ts_utc begins a new target period." Still open: since `health.weight_target` only has `(ts_utc PK, weight_total_g)`, should we add a nullable `target_date date` column for the attainment date (leaving `ts_utc` as the target effective timestamp), and hide only the projection line (while still showing the target reference line) when `target_date` is null or in the past? Default: yes (add nullable `target_date date` column; reference line always runs from `ts_utc` until next `ts_utc`; projection line capped at 1 lb/day, floored at 170 lb, hidden if `target_date` is null or past).
  - **Answer:** yes, add a new column for the target_date. Projection should be independent of the target based on recorded weights and BMR estimates from the calories burned/calories consumed elsewhere in the app. So always show the projection, and we'll incorporate the target dates into visualizations later.
  - **Decision:** Add nullable `target_date date` column to `health.weight_target`; chart step-function target reference lines from each `ts_utc` until the next `ts_utc`; always show a target-independent projection derived from recorded weights and BMR/calorie estimates (capped at 1 lb/day, floored at 170 lb).
  - **Rationale:** Controls the exact projection math, empty/past-date behavior, and y-axis bounds in AC-5 and AC-6.
  - **Status:** resolved

- **OQ-5** Photo upload behavior and filename timestamp format
  - **Question:** You said: "photos are uploaded indepdently so they can be parsed with no image recognition. Extension should be preserved, and any metadata that can be scraped from the photo should be stored in the table. Sample photo is: \"C:\\Users\\rickb\\vsProjects\\PiFitness\\.features\\design_reference\\PXL_20270101_193824904.RAW-01.MP.COVER.jpg\"." (Note: the `design_reference/` folder deletion issue was logged to backlog as B31.) Still open: `health.photo_metadata` currently only has `(captured_at_utc PK, photo_type text, file_name text)`. Should we add a nullable `metadata_json jsonb` column to store the scraped image/EXIF metadata (width, height, format, file size, camera Make/Model/Software/Orientation/DateTime, excluding raw binary blobs and GPS coordinates), and use the EXIF `DateTime` (or upload UTC time if absent) for `captured_at_utc` and filename `{photo_type}_{YYYYMMDD_HHMMSS_ffffff}.{ext}`? Default: yes (add nullable `metadata_json jsonb`, exclude raw binary and GPS, use EXIF timestamp when present with UTC fallback).
  - **Answer:** Yes to new column with the metadata.
  - **Decision:** Add nullable `metadata_json jsonb` column to `health.photo_metadata` storing scraped image/EXIF metadata (excluding raw binary blobs and GPS), using EXIF `DateTime` with UTC fallback for `captured_at_utc` and filename `{photo_type}_{YYYYMMDD_HHMMSS_ffffff}.{ext}`.
  - **Rationale:** Defines the additive migration on `health.photo_metadata`, privacy handling for GPS EXIF, and timestamp source in AC-2.
  - **Status:** resolved

- **OQ-6** Health module tabs, Weight tile placement, and streak calendar
  - **Question:** Should `/health` render the combined Photo & Dimension Intake as the default view and Targets & Cycles as a second tab (instead of 4 separate placeholder tabs), place the Weight tile on `/` with `span: 'full'` right below `CalorieDeficitTile` (`order: 35`), and count the weigh-in streak in consecutive local calendar days ending today (or yesterday if no weigh-in yet today)? Default: yes (two tabs: Intake and Targets & Cycles; full-span tile at `order: 35`; local calendar day streak ending today or yesterday).
  - **Answer:** Yes to the recommendations.
  - **Decision:** Two tabs on `/health` (`Intake` default with combined photo + dimension intake; `Targets & Cycles` second tab); full-span Weight tile on `/` at `order: 35` below `CalorieDeficitTile`; streak counted in consecutive local calendar days ending today or yesterday.
  - **Rationale:** Defines navigation structure on `/health`, tile order/layout on `/`, and streak calculation in AC-1, AC-4, and AC-5.
  - **Status:** resolved

## Task Plan

### T01 Add additive migrations for weight target date and photo metadata JSON
- **Surface:** database
- **Skill:** postgres
- **Points:** 1
- **Depends-on:** none
- **Traces-to:** AC-2, AC-6
- **Anchors:**
  - `create`: `deploy/migrations/20270101131500_add_health_target_date_and_photo_metadata.sql`
  - `pattern`: `deploy/migrations/20261223160000_add_recipe_step_timer_mode.sql`
- **Detail:** Create an additive SQL migration adding nullable `target_date date` to `health.weight_target` and nullable `metadata_json jsonb` to `health.photo_metadata`, each with a `COMMENT ON COLUMN`.
  Finding: `health.weight_target` currently has `(ts_utc timestamptz PK, weight_total_g integer)`; `ts_utc` marks when a target period begins and `target_date` stores the attainment date.
  Finding: `health.photo_metadata` currently has `(captured_at_utc timestamptz PK, photo_type text, file_name text)`; `metadata_json` stores scraped image/EXIF metadata (excluding raw binary blobs and GPS).
  Finding: `health.body_dimensions` and `activities.training_cycle_dates` require no schema changes.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -c "from pathlib import Path; s=Path('deploy/migrations/20270101131500_add_health_target_date_and_photo_metadata.sql').read_text(); assert 'target_date' in s and 'metadata_json' in s and 'COMMENT ON COLUMN' in s"
- **Status:** complete

### T02 Add health intake schemas and query writers
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T01
- **Traces-to:** AC-2, AC-3, AC-6
- **Anchors:**
  - `modify`: `backend/pifitness/health/schemas.py`
  - `modify`: `backend/pifitness/health/queries.py` `add_photo_metadata`
  - `modify`: `backend/pifitness/health/queries.py` `add_body_dimensions`
  - `modify`: `backend/pifitness/health/queries.py` `add_weight_target`
  - `modify`: `backend/pifitness/health/queries.py` `get_weight_targets`
- **Detail:** Add Pydantic request/response models for photo upload, cm body dimensions, weight targets, training cycles, and weight summary. Update `add_photo_metadata`, `add_body_dimensions`, `add_weight_target`, and `get_weight_targets` for the new columns and optional `neck_cm`, and add `add_training_cycle`.
  Interface: `BodyDimensionsRequest(butt_cm: float, waist_cm: float, stomach_cm: float, chest_cm: float)`
  Interface: `WeightTargetRequest(weight_lb: float, target_date: Optional[str] = None)`
  Interface: `TrainingCycleRequest(cycle_start_date: str, cycle_name: Optional[str] = None)`
  Interface: `PhotoUploadResponse(photo_type: str, file_name: str, captured_at_utc: str, metadata_json: Dict[str, Any])`
  Interface: `add_training_cycle(cycle_start_date: str, cycle_name: Optional[str] = None) -> Union[str, List[str]]` inserts into `activities.training_cycle_dates` defaulting `cycle_name` to `Cycle YYYY-MM-DD`.
  Finding: `health.body_dimensions` stores cm directly (`butt_cm`, `waist_cm`, `stomach_cm` for Belly, `chest_cm`); no mm-to-cm conversion is needed.
  Finding: `activities.training_cycle_dates` feeds `activities.vw_segments_details_ranked` and leaderboard views; preserve PK `cycle_start_utc` and `cycle_name text`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/queries.py
- **Status:** complete

### T03 Add weight summary query and GET endpoint with projection
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 3
- **Depends-on:** T02
- **Traces-to:** AC-4, AC-5
- **Anchors:**
  - `modify`: `backend/pifitness/health/queries.py` `_compute_base_rate`
  - `modify`: `backend/pifitness/health/router.py` `router`
- **Detail:** Add `get_weight_summary()` computing latest weight (lb), 7d delta, 7d sparkline series, 30d history, consecutive local-calendar-day weigh-in streak (ending today or yesterday), step-function target periods (`ts_utc` until next `ts_utc`), and a target-independent forward projection derived from recorded weights and `_compute_base_rate` / calorie estimates capped at 1 lb/day and floored at 170 lb. Expose `GET /api/health/weight-summary` on `router`.
  Interface: `get_weight_summary() -> Dict[str, Any]` returns `latest_weight_lb`, `latest_ts_utc`, `delta_7d_lb`, `streak_days`, `sparkline_7d`, `history_30d`, `target_periods`, `projection`, and `y_axis_bounds`.
  Finding: Reuse `health.body_composition_raw.weight_total_g` (grams * 0.00220462 = lb) and existing `_compute_base_rate(now)` in `backend/pifitness/health/queries.py` (do not duplicate BMR math).
  Finding: Target reference lines are step-functions active from each `ts_utc` until the subsequent `ts_utc`; projection is independent of target dates and always shown.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/queries.py
- **Status:** complete

### T04 Add photo upload, dimensions, weight target, and training cycle endpoints
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T02
- **Traces-to:** AC-2, AC-3, AC-6
- **Anchors:**
  - `modify`: `backend/pifitness/health/router.py` `router`
  - `read`: `backend/pifitness/core/files.py` `body_photo_path`
- **Detail:** Add `POST /api/health/photos` (multipart single-photo upload for `photo_type` = `front`|`side`), `POST /api/health/dimensions`, `POST /api/health/weight-targets`, and `POST /api/health/training-cycles`. For photo uploads, preserve the lowercased file extension, extract image/EXIF metadata with Pillow (excluding raw binary blobs and GPS coordinates), use EXIF `DateTime` or UTC fallback for `captured_at_utc` and filename `{photo_type}_{YYYYMMDD_HHMMSS_ffffff}.{ext}` (bumping microseconds if needed to avoid PK collision), save into `body_photo_path()`, and call `add_photo_metadata`.
  Finding: `body_photo_path()` already exists in `backend/pifitness/core/files.py` and creates `<LOCAL_STORAGE_PATH>/body_photos` if missing.
  Finding: Sample photo `PXL_20270101_193824904.RAW-01.MP.COVER.jpg` contains JPEG EXIF tags (`Make`, `Model`, `Software`, `Orientation`, `DateTime`, `GPSInfo`); strip `GPSInfo` and bytes before persisting JSON.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/health/router.py
- **Status:** complete

### T05 Add health intake and weight summary types, API client methods, and hook
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T03, T04
- **Traces-to:** AC-1, AC-2, AC-3, AC-4, AC-5, AC-6
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/types/home-contract.ts` `HomeTileDefinition`
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `API`
  - `modify`: `frontend/pifitness/src/hooks/useHome.ts` `homeKeys`
- **Detail:** Add TypeScript types for `WeightSummaryResponse`, `WeightPoint`, `WeightTargetPeriod`, `BodyDimensionsRequest`, `WeightTargetRequest`, `TrainingCycleRequest`, and `PhotoUploadResponse`. Add `API.health` methods (`uploadPhoto`, `addDimensions`, `addWeightTarget`, `addTrainingCycle`, `getWeightSummary`) following `API.scrabble.solveImage` for `FormData`, and export `useWeightSummary()` from `useHome.ts`.
  Interface: `useWeightSummary()` returns React Query result for `WeightSummaryResponse` from `GET /api/health/weight-summary`.
  Interface: `API.health.uploadPhoto(photoType: 'front' | 'side', file: File): Promise<PhotoUploadResponse>`
  Interface: `API.health.addDimensions(req: BodyDimensionsRequest): Promise<{ status: string }>`
  Interface: `API.health.addWeightTarget(req: WeightTargetRequest): Promise<{ status: string }>`
  Interface: `API.health.addTrainingCycle(req: TrainingCycleRequest): Promise<{ status: string }>`
  Finding: Follow `API.scrabble.solveImage` in `frontend/pifitness/src/lib/api-client.ts` for multipart `FormData` upload (do not set `Content-Type: application/json`).
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T06 Create WeightTile homepage tile and register it in tileRegistry
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T05
- **Traces-to:** AC-4, AC-5
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/components/home/WeightTile.tsx`
  - `modify`: `frontend/pifitness/src/app/components/home/tileRegistry.tsx` `HOME_TILES`
  - `pattern`: `frontend/pifitness/src/app/components/home/CalorieDeficitTile.tsx` `CalorieDeficitTile`
  - `planned` <- T05 `frontend/pifitness/src/hooks/useHome.ts` `useWeightSummary()`
- **Detail:** Build `WeightTile` modeled on `CalorieDeficitTile`, displaying the latest weight in lbs, 7-day delta, consecutive-day weigh-in streak badge, and a 7-day sparkline. Clicking opens a Chart.js modal showing the last 30 days of weight, step-function target reference line(s), target-independent projection line, and y-axis buffered ±5 lb around min/max of in-range weights and target. Register it in `HOME_TILES` with `span: 'full'` and `order: 35`.
  Interface: `default export function WeightTile(): JSX.Element`
  Finding: Register right below `CalorieDeficitTile` (`order: 30`) using `order: 35`, `span: 'full'`, and handle loading/error/empty states gracefully at 360x740 and 448x875.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T07 Rebuild Health module tabs for intake and targets/cycles
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T05
- **Traces-to:** AC-1, AC-2, AC-3, AC-6
- **Anchors:**
  - `modify`: `frontend/pifitness/src/stores/uiStore.ts` `MODULE_SUB_PAGES`
  - `modify`: `frontend/pifitness/src/app/health/page.tsx` `HealthPage`
  - `planned` <- T05 `frontend/pifitness/src/lib/api-client.ts` `API.health.uploadPhoto(photoType: 'front' | 'side', file: File): Promise<PhotoUploadResponse>`
- **Detail:** Replace the four placeholder entries in `MODULE_SUB_PAGES.health` with two tabs: `intake` (`Intake`) and `targets-cycles` (`Targets & Cycles`). In `HealthPage`, render independent front/side photo upload controls directly above the 4-field centimeter body dimension form (Butt, Waist, Belly, Chest) on `Intake`, and the training cycle start date (+ optional Cycle Name defaulting to `Cycle YYYY-MM-DD`) and weight target (lbs) + target attainment date form on `Targets & Cycles`, each with clear loading/success/error feedback at 360x740 and 448x875.
  Finding: `HealthPage` currently reads `useUIStore().activeSubPage || TABS[0].id` and renders a placeholder box; preserve existing desktop and landscape tab strip styling.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
