---
feature-id: feat-recipe-cook-capture-redesign
title: Recipe cook and capture redesign
category: Enhancement
status: in-progress
created: 2026-12-23
last-updated: 2026-12-23
surfaces: RecipeCook, RecipeCreate, RecipeSteps, RecipeEdit, RecipeBox, Layout, uiStore, food-contract, food/router.py, food/queries.py, food/schemas.py, food.recipe_steps, food.recipe_cook_states
points: 19
request: .features/descriptions/feat-recipe-cook-capture-redesign.md
---

# Design: Recipe cook and capture redesign

## Resume Here
**progress:** 8/8 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `table:food.recipe_steps` (lineage: written by `_write_recipe_children`, read by `get_recipe`; PK `step_id`, cols `recipe_id, step_no, instruction, timer_seconds`; unique `(recipe_id, step_no)`). Needs additive `timer_mode` column (`'once' | 'repeat'`, default `'once'`).
- `table:food.recipe_cook_states` (lineage: written by `save_cook_state`, cleared by `clear_cook_state`/`complete_recipe`/`delete_recipe`, read by `get_cook_state`; PK `recipe_id`, jsonb cols `checked_steps, checked_foods, timers`). JSONB schema evolves in-app with legacy read compatibility.
- `endpoint:GET/PUT /api/food/recipes/{recipe_id}` & `POST /api/food/recipes` (`backend/pifitness/food/router.py:515-563`): handlers `create_recipe`, `recipe_detail`, `edit_recipe` calling `save_recipe`, `get_recipe`, `update_recipe`, `_write_recipe_children` (`backend/pifitness/food/queries.py:737-1014`).
- `endpoint:GET/PUT/DELETE /api/food/recipes/{recipe_id}/cook` (`backend/pifitness/food/router.py:591-635`): handlers `cook_session`, `update_cook_session`, `discard_cook_session` calling `get_cook_state`, `save_cook_state`, `clear_cook_state` (`backend/pifitness/food/queries.py:1073-1147`). Validation checks `timers[i].ends_at` ISO-8601 when present.
- `backend/pifitness/food/schemas.py` & `frontend/pifitness/src/lib/types/food-contract.ts`: `RecipeStep`, `RecipeStepDetail`, `CookTimer`, `CookStateUpdate`, `CookState`. Keep shapes mirrored.
- `frontend/pifitness/src/app/food/components/RecipeCook.tsx`: current all-steps checklist + `StepFoods` + `StepTimer`; wake lock, 1s tick, `remainingSeconds`, `formatCountdown`, `foodCheckKey`. Redesign into focused one-step-at-a-time view + docked timer panel.
- `frontend/pifitness/src/app/food/components/RecipeCreate.tsx`, `RecipeSteps.tsx`, `RecipeEdit.tsx`: current long capture form with separate `Find ingredients`, `Ingredients`, and `RecipeSteps` attach UI. Gotcha: `detailToEditInitial` (`RecipeCreate.tsx:86-113`) sets `kcalPer100g: null` for existing recipes, so existing-recipe nutrition preview is unavailable unless hydrated or shown as `kcal n/a`.
- `frontend/pifitness/src/app/food/components/RecipeBox.tsx`: mode machine (`list | create | cook | edit`); passes callbacks into `RecipeCook`, `RecipeCreate`, `RecipeEdit`.
- `frontend/pifitness/src/app/components/Layout.tsx` & `frontend/pifitness/src/stores/uiStore.ts`: bottom nav rendered in `Layout.tsx` for `layoutVariant === 'portrait' && !isKiosk`. Add transient `hideBottomNav` flag in `uiStore` toggled by `RecipeCook` mount/unmount (per OQ-6).
- Existing reusable patterns: `FoodSearchPicker.tsx` (search/barcode/suggestions, persist-at-pick `POST /api/food/persist`), `AmountPicker.tsx`, `food-ui.tsx` (`Section`, `EmptyBox`, `ErrorBox`, `LoadingSkeleton`).

### Principles Alignment
- `docs/UI_PRINCIPLES.md`: mobile-first (`360x740`, `448x875`), token-only Tailwind classes, ≥44px touch targets, dark/light safe.
- `docs/ARCHITECTURE.md` / `docs/DATABASE_PRINCIPLES.md`: additive schema change only; keep full-replace save semantics and batched SQL queries.

### Approach
1. **Cook mode (`RecipeCook`)**: Hide bottom nav via `uiStore.hideBottomNav` while active. Show one step at a time (large instruction, tappable ingredient rows with qty/unit only—no nutrition, next-step preview or "Last step", segmented progress bar). Derive initial step from first unchecked step in `checked_steps`; advance only via "Done, next step", with Back to earlier steps; last step shows "Finish recipe" keeping existing confirmation modal. Recipes with 0 steps render a single "Combine" step with all ingredients. Keep wake lock and debounced full-replace cook-state persist.
2. **Timer dock**: Dock compact timer rows at bottom on every step (capped height with internal scroll when many). Support multiple independent timers (including >1 per step), step-default editable label, repeatable `+1` (+1 min) button, `repeat` mode one-tap Restart, Dismiss/Done, one-off `+ Timer` modal, red flash + highlight + Web Audio alert on finish. After expiring, timers count into the negative (e.g. `-0:15`) to show extra cooking time. Normalize legacy `{step_no, ends_at}` entries on load.
3. **Capture mode (`RecipeCreate` + `RecipeSteps` + `RecipeEdit`)**: Main screen shows title, yield count/unit, category, nutrition preview, compact step list (edit/remove/reorder), `+ Add step`, `Save · N ingredients`, and Delete (edit mode). Tapping a step opens single-step editor with instruction, step ingredients (`FoodSearchPicker` + inline qty/unit), and `None | Once | Repeat` timer control. Derive recipe `ingredients` client-side from step foods (keeping `SaveRecipeRequest` unchanged). Preserve existing unassigned ingredients in an explicit list flagged red with non-blocking warning on save, and show them under "Other ingredients" when cooking.

### Data and Migrations
- Additive dbmate migration in `deploy/migrations/` (run by user when launching local DEV): `ALTER TABLE food.recipe_steps ADD COLUMN IF NOT EXISTS timer_mode TEXT NOT NULL DEFAULT 'once';` with check constraint for `('once', 'repeat')`.
- `food.recipe_cook_states.timers` (JSONB): add `id: string`, `label: string`, `duration_seconds: number`, `mode: 'once' | 'repeat'`, make `step_no: number | null`; keep `ends_at: string` required. Legacy rows normalized on read.

### API Changes
- `RecipeStep` / `RecipeStepDetail`: add optional `timer_mode: 'once' | 'repeat' = 'once'`.
- `CookTimer`: add `id`, `label`, `duration_seconds`, `mode`, make `step_no` optional; `ends_at` remains a required ISO-8601 string (updated when `+1` adds 60s or on Restart).
- `PUT /api/food/recipes/{recipe_id}/cook`: keep `ends_at` ISO-8601 validation. Keep `POST /api/food/persist` unchanged.

## Acceptance Criteria
- [ ] AC-1: Open a multi-step recipe in cook mode at 360x740 and 448x875 -> one step is shown at a time with large readable instruction, its ingredient names + qty/unit (no nutrition), a short preview of the next step, and "Last step" on the final step (covers B1)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-2: Open recipes with 1, 3, and 8+ steps in cook mode at 360x740 and 448x875 -> progress indicator accurately shows current position for any step count without overflowing (covers B2)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-3: Tap an ingredient row on the current step, then tap it again -> row toggles checked/unchecked visually and persists (covers B3)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-4: Check the last ingredient on a step, then tap "Done, next step", then navigate back to an earlier step -> checking the last ingredient does not advance; "Done, next step" advances; back control returns to earlier steps (covers B4)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-5: On the last step tap "Finish recipe", verify confirmation modal, cancel once, then confirm -> confirmation matches today's no-undo dialog; confirming increments `times_prepared` and clears cook state (covers B5)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-6: View a step with a configured timer -> a start button shows the step's duration and starts that timer on tap (covers B6)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-7: Start timers and move across steps at 360x740 and 448x875 -> all active timers appear as compact rows docked at the bottom on every step with name, countdown, repeatable `+1` (+1 min) button, and Dismiss/Done (no Pause); with many timers (e.g. 5+) the dock scrolls internally without pushing the step off screen (covers B7)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-8: Start two timers from the same step (and one from another step), tap `+1` repeatedly on one, and optionally rename them -> each timer runs independently with its own countdown (increased by 60s per `+1` tap) and label (default from step, editable e.g. "Pasta", "Sauce") (covers B8)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-9: Let a once timer and a repeat timer expire -> each finished row is highlighted, flashes red, plays a sound, and counts into the negative (e.g. `-0:15`) until acted on; repeat timer offers one-tap Restart (plain restart, no side tracking) using its stored duration (covers B9)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-10: Tap "+ Timer", enter a name and duration, and start -> a one-off timer belonging to no step appears in the bottom dock and counts down independently (covers B10)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-11: Check ingredients, advance steps, start timers, leave the screen or sleep device, and return -> checked ingredients, current step position, and timer states restore accurately; screen wake lock is requested while cooking (covers B11)
  - auto: `python -m py_compile backend/pifitness/food/router.py backend/pifitness/food/queries.py backend/pifitness/food/schemas.py`
- [ ] AC-12: Open create/edit capture screen at 360x740 and 448x875 -> main screen shows title, yield amount, yield unit, category, nutrition preview, compact step list, "+ Add step", and "Save · N ingredients" (covers B12)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-13: Tap an existing step or "+ Add step" -> single-step editor opens with instruction, that step's ingredients (editable qty and unit), and timer setting (covers B13)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-14: Inside the step editor, add a food via search, barcode (scan/manual), and suggestions -> reuses `FoodSearchPicker` and `AmountPicker` with persist-at-pick (`POST /api/food/persist`) and adds the ingredient to the step (covers B14)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-15: Add ingredients across multiple steps (including the same food twice with same unit vs different unit) -> recipe ingredient list totals automatically from steps (same `(food_id, unit)` summed; different units kept as separate lines) with no double-entry or "Attach" control; save sends the aggregated list (covers B15)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-16: In the step editor, toggle timer between None, Once, and Repeat -> None hides duration; Once and Repeat show duration inputs; saved `timer_mode` persists on reload (covers B16)
  - auto: `python -m py_compile backend/pifitness/food/schemas.py backend/pifitness/food/queries.py`
- [ ] AC-17: Edit a step's instruction/timer/ingredients, reorder steps, and remove a step -> step numbers stay contiguous and changes persist after save and reload (covers B17)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-18: Open an existing recipe (including one with unassigned ingredients, one with old cook timers, and one with no steps) -> unassigned ingredients are flagged red in the capture ingredients list with a non-blocking warning on save and shown in an "Other ingredients" group while cooking; old cook timers load without error; no-step recipes show a single "Combine" step with all ingredients (covers B18)
  - auto: `python -m py_compile backend/pifitness/food/queries.py`
- [ ] AC-19: Open an existing recipe in edit mode and tap Delete recipe -> confirmation modal appears; confirming soft-deletes the recipe and returns to the recipe list (covers B19)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-20: Open a recipe in cook mode, then navigate to capture/step-edit screens on portrait viewport (360x740, 448x875) -> bottom navigation is hidden while cooking is active and visible on capture and step-edit screens (covers B1, B12, B13)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-21: Start a step timer and rename it (e.g. "Pasta", "Sauce"), or create a named one-off timer -> dock shows the renamed label and keeps it after reload (covers B7, B8, B10)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: Redesign recipe cooking into a focused, large-text one-step-at-a-time screen with a persistent bottom timer dock supporting multiple independent, repeat, and one-off timers, and redesign recipe create/edit into a compact summary screen where each step opens in a single-step editor that owns its own ingredients and timer mode while building the recipe's ingredient list automatically. Existing recipes, nutrition calculation, categories, diary/foods/Tri-Tip/recipe list screens, persist-at-pick, delete recipe, and finish confirmation stay the same, with no auto-advancing steps or auto-restarting timers. I am assuming scope is exactly B1 to B19. Is this right? Default: yes, this is right.
  - **Answer:** Correct.
  - **Decision:** Scope confirmed as B1 to B19.
  - **Rationale:** The agreed Decision sets the scope and overrides the request where they differ; if anything is missing or out of scope, the design and ACs change before drafting.
  - **Status:** resolved

- **OQ-2** Unassigned ingredients
  - **Question:** You said: "This should be flagged during recipe creation -- there should be done when the recipe is completely created. If there are, flag them as red in the ingredients list.". Still open: should unassigned ingredients block saving or only flag red in the ingredients list on capture (and when cooking an existing recipe that has them, show them in an "Other ingredients" group)? Default: flag them red in the ingredients list and warn without blocking save, and show them in an "Other ingredients" group when cooking.
  - **Answer:** Yes,default.
  - **Decision:** Flag unassigned ingredients red in the ingredients list and warn without blocking save on capture; show them in an "Other ingredients" group when cooking.
  - **Rationale:** Changes how existing recipes with unattached ingredients are displayed and edited so none are silently dropped (B18), and whether cooking shows an extra group.
  - **Status:** resolved

- **OQ-3** Cooking a recipe with no steps
  - **Question:** Steps stay optional today. What should cooking show for a recipe with no steps? Default: show a single view with the recipe's ingredients (checkable), the one-off timer option, and the "Finish recipe" button.
  - **Answer:** Yes, default to a single step, listing all ingredients, with the instruction "Combine"
  - **Decision:** For a recipe with no steps, show a single step listing all ingredients (checkable) with instruction "Combine", plus one-off timer option and "Finish recipe".
  - **Rationale:** Determines the empty-steps state, progress indicator behavior, and ACs for cooking recipes that have no steps.
  - **Status:** resolved

- **OQ-4** Finished timer alert
  - **Question:** Should a finished timer also flash red as it does now, play a sound, or only highlight its row? Default: highlight its row clearly and keep flashing red as it does now, with no sound.
  - **Answer:** Flash and play a sound.
  - **Decision:** Highlight the finished timer row, flash red, and play a sound.
  - **Rationale:** Changes the visual/audio alert behavior and ACs for finished timers (B9).
  - **Status:** resolved

- **OQ-5** Timer naming and two-sided tracking
  - **Question:** You said: "Default from the step". Still open: should users also be able to rename a timer, and should repeat timers track side 1 / side 2 or just use a plain restart? Default: allow renaming, and plain restart only (no side 1 / side 2 tracking).
  - **Answer:** Yes, user can rename a timer (e.g. 'Pasta' and 'Sauce' when making spaghetti)
  - **Decision:** Default timer name from the step with option to rename (e.g. "Pasta", "Sauce"), and plain restart only (no side 1 / side 2 tracking).
  - **Rationale:** Affects the `CookTimer` data shape, timer creation/rename UI, repeat-timer control, and ACs (B7-B10).
  - **Status:** resolved

- **OQ-6** Bottom navigation visibility
  - **Question:** You said: "Yes, you can hide bottom navigation while cooking is active.". Still open: should bottom navigation stay visible while on the capture and step-edit screens (create/edit)? Default: hide while cooking, keep visible on capture and step-edit screens.
  - **Answer:** Yes to default
  - **Decision:** Hide bottom navigation while cooking is active; keep bottom navigation visible on the capture and step-edit screens.
  - **Rationale:** Changes screen chrome, available vertical space for the step content and timer dock, and layout ACs at 360x740 and 448x875.
  - **Status:** resolved

- **OQ-7** Nutrition preview on capture screen
  - **Question:** Should the nutrition preview stay on the capture screen? The mockups leave it out. Default: no, omit it from the capture screen.
  - **Answer:** I 
  - **Decision:** Keep the nutrition preview on the capture screen (to verify ingredients); during cooking, show only ingredient weights/quantities.
  - **Rationale:** Changes what sections appear on the main capture screen (B12) and its corresponding ACs.
  - **Status:** resolved

- **OQ-8** Same food in different units when totalling ingredients
  - **Question:** When the same food appears across multiple steps with the same unit, quantities are summed. If the same food appears in different units (e.g. `100 g` and `2 tbsp`), should they stay as separate lines per `(food_id, unit)` rather than attempting a conversion? Default: yes, keep separate lines per `(food_id, unit)`.
  - **Answer:** Yes, keep as seperate
  - **Decision:** Keep separate ingredient lines per `(food_id, unit)` when the same food appears in different units; sum quantities only when both `food_id` and `unit` match.
  - **Rationale:** Changes client-side ingredient aggregation (B15, AC-15) and avoids silent unit-conversion errors.
  - **Status:** resolved

- **OQ-9** Pause/Resume control on running timers
  - **Question:** The reference mockups show a `Pause` button on running timer rows. Should timers support Pause/Resume (storing remaining seconds when paused) plus a Dismiss/Done control, or only Done/Remove? Default: yes, support Pause/Resume and Dismiss/Done (plus Restart for repeat timers).
  - **Answer:** No pause is needed, but a +1 button that can be tapped repeatedly to add minutes to the timer would be helpful. After a timer experise, it should count into the negative to display how much "extra" the cooking has been.
  - **Decision:** No Pause/Resume. Running timers show a repeatable `+1` (+1 min) button and Dismiss/Done; expired timers count into the negative until acted on, with Restart for repeat timers.
  - **Rationale:** Changes `CookTimer` fields (`paused_remaining_s`, nullable `ends_at`), backend `ends_at` validation, and timer dock ACs (AC-7, AC-8).
  - **Status:** resolved

- **OQ-10** Additive DEV migration for `timer_mode`
  - **Question:** No `migrations/` directory exists in the repo, and `food.recipe_steps` needs a new `timer_mode` column (`'once' | 'repeat'`, default `'once'`). Should we add an idempotent SQL migration script (targeting DEV only) and apply it to DEV during execution? Default: yes, add an additive idempotent SQL script and apply it to DEV only.
  - **Answer:** dbmate migrations go here: C:\Users\rickb\vsProjects\PiFitness\deploy\migrations and are executed by user when local environment is launched for dev review.
  - **Decision:** Add an additive dbmate migration in `deploy/migrations/` for `food.recipe_steps.timer_mode` (`'once' | 'repeat'`, default `'once'`); user runs migrations when launching local DEV.
  - **Rationale:** Confirms the database change path for B16 / AC-16 before planning.
  - **Status:** resolved

## Task Plan

### T01 Add timer_mode dbmate migration
- **Surface:** database
- **Skill:** postgres
- **Points:** 1
- **Depends-on:** none
- **Traces-to:** AC-16
- **Anchors:**
  - `create`: `deploy/migrations/20261223160000_add_recipe_step_timer_mode.sql`
  - `pattern`: `deploy/migrations/20261222000000_fix_resting_hr_carry_forward.sql`
- **Detail:** Add an additive idempotent dbmate migration adding `timer_mode TEXT NOT NULL DEFAULT 'once'` with a check constraint `IN ('once', 'repeat')` to `food.recipe_steps`, plus matching `-- migrate:down` cleanup. Do not execute against production; user runs dbmate migrations when launching local DEV.
  - Finding: `food.recipe_steps` currently has columns `step_id`, `recipe_id`, `step_no`, `instruction`, `timer_seconds` with unique index `(recipe_id, step_no)`.
  - Finding: Include `COMMENT ON COLUMN food.recipe_steps.timer_mode IS ...` in `-- migrate:up`.
  - Finding: Migration filename follows `deploy/migrations/YYYYMMDDHHMMSS_<slug>.sql`.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/food/schemas.py
- **Status:** complete

### T02 Extend backend recipe step and cook timer schemas and queries
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T01
- **Traces-to:** AC-11, AC-16, AC-18
- **Anchors:**
  - `modify`: `backend/pifitness/food/schemas.py` `RecipeStep`, `RecipeStepDetail`, `CookTimer`
  - `modify`: `backend/pifitness/food/queries.py` `_write_recipe_children`, `get_recipe`, `get_cook_state`, `save_cook_state`
  - `read`: `backend/pifitness/food/router.py` `update_cook_session`
- **Detail:** Add optional `timer_mode: Literal["once", "repeat"] = "once"` to `RecipeStep` and `RecipeStepDetail`, and persist/select it in `_write_recipe_children` and `get_recipe`. Extend `CookTimer` with optional backward-compatible fields `id`, `label`, `duration_seconds`, `mode`, and optional `step_no: Optional[int] = None` while keeping `ends_at: str` required. Normalize legacy `{step_no, ends_at}` timer dicts in `get_cook_state` without failing on old rows.
  - Finding: `router.py:601-624` (`update_cook_session`) already validates `datetime.fromisoformat(t.ends_at)` for every timer and passes `[t.model_dump() for t in req.timers]` to `save_cook_state`.
  - Finding: `queries.py:777-816` (`_write_recipe_children`) does a full DELETE+INSERT replace of `food.recipe_steps` and batched multi-row INSERT into `food.recipe_step_foods`.
  - Finding: `queries.py:884-949` (`get_recipe`) reads `recipe_steps` in `step_no` order and joins `recipe_step_foods` with `foods`.
  - Finding: Existing recipes have no `timer_mode` stored until migrated, so default `'once'` keeps them valid.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/food/schemas.py backend/pifitness/food/queries.py backend/pifitness/food/router.py
- **Status:** complete

### T03 Mirror timer_mode and CookTimer fields in frontend contract
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T02
- **Traces-to:** AC-7, AC-8, AC-9, AC-10, AC-16, AC-18, AC-21
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/types/food-contract.ts` `RecipeStep`, `RecipeStepDetail`, `CookTimer`
  - `modify`: `frontend/pifitness/src/app/food/components/RecipeCook.tsx` `RecipeCook`
- **Detail:** Add `TimerMode = 'once' | 'repeat'`, optional `timer_mode?: TimerMode` on `RecipeStep` and `RecipeStepDetail`, and optional `id?: string`, `label?: string`, `duration_seconds?: number`, `mode?: TimerMode` plus `step_no: number | null` on `CookTimer`. Keep `ends_at: string` required and mirror `backend/pifitness/food/schemas.py`. In `RecipeCook.tsx`, guard `t.step_no !== null` in the `expired` memo check so type-checking stays green until T05 redesigns `RecipeCook.tsx`.
  - Finding: `CookTimer` is currently `{ step_no: number; ends_at: string }` at `food-contract.ts:328-333`.
  - Finding: `RecipeStep` and `RecipeStepDetail` are at `food-contract.ts:266-305`.
  - Finding: `RecipeCook.tsx:208` passes `t.step_no` into `cleared.includes(...)`, which expects `number`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T04 Support hiding bottom nav while cooking is active
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-20
- **Anchors:**
  - `modify`: `frontend/pifitness/src/stores/uiStore.ts` `UIState`, `useUIStore`
  - `modify`: `frontend/pifitness/src/app/components/Layout.tsx` `Layout`
- **Detail:** Add transient `hideBottomNav: boolean` state (default `false`) and `setHideBottomNav: (hide: boolean) => void` action to `uiStore`. In `Layout.tsx`, suppress the portrait bottom navigation bar and its `pb-20` main padding whenever `hideBottomNav` is true (keeping desktop/landscape sidebars and capture/step-edit chrome unchanged).
  - Finding: `Layout.tsx:90-99` renders the portrait bottom nav when `!isKiosk && isPortrait` and adds `pb-20` on `<main>` at line 87.
  - Finding: `useUIStore` in `frontend/pifitness/src/stores/uiStore.ts` manages global nav state with Zustand.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T05 Redesign RecipeCook into focused step-by-step view
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T03, T04
- **Traces-to:** AC-1, AC-2, AC-3, AC-4, AC-5, AC-6, AC-11, AC-18, AC-20
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/food/components/RecipeCook.tsx` `RecipeCook`
  - `read`: `frontend/pifitness/src/app/food/components/food-ui.tsx` `ErrorBox`
  - `read`: `frontend/pifitness/src/stores/uiStore.ts` `useUIStore`
- **Detail:** Redesign `RecipeCook` to render one step at a time with large readable instruction, tappable ingredient rows showing name and qty/unit only (no nutrition), segmented progress bar working for any step count, next-step preview or "Last step" label, Back control, "Done, next step" (never auto-advancing on last ingredient check), and "Finish recipe" keeping the existing confirmation modal. Toggle `useUIStore.setHideBottomNav(true)` on mount and `false` on unmount. Derive initial step from first unchecked step in `checked_steps`; for 0-step recipes synthesize a single "Combine" step containing all ingredients; show unassigned ingredients from existing recipes in an "Other ingredients" group; keep wake lock and debounced full-replace cook-state persist.
  - Finding: `RecipeCook.tsx:49-334` currently renders all steps as cards with two checkbox levels and auto-sorts checked steps to the bottom.
  - Finding: `foodCheckKey` (`RecipeCook.tsx:21-23`) identifies step-food checks as `${step_no}|${food_id}|${unit}`.
  - Finding: Keep `remainingSeconds` and `formatCountdown` exported so existing callers/helpers stay compatible.
  - Finding: Follow `docs/UI_PRINCIPLES.md`: token-only Tailwind classes, >=44px touch targets, readable at 360x740 and 448x875.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T06 Add persistent bottom timer dock and one-off timer modal
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T05
- **Traces-to:** AC-6, AC-7, AC-8, AC-9, AC-10, AC-11, AC-18, AC-21
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/food/components/CookTimerDock.tsx`
  - `modify`: `frontend/pifitness/src/app/food/components/RecipeCook.tsx` `RecipeCook`
  - `pattern`: `frontend/pifitness/src/app/food/components/food-ui.tsx` `ErrorBox`
- **Detail:** Create `CookTimerDock.tsx` rendering compact docked bottom timer rows with internal vertical scroll when many timers exist so the step never gets pushed off screen. Support multiple independent timers (including >1 from the same step), editable label (default from step), repeatable `+1` (+1 min) button (no Pause), Dismiss/Done, one-tap Restart for `repeat` timers (plain restart, no side tracking), `+ Timer` modal for named one-off timers (`step_no: null`), negative overtime countdown after expiry, and highlighted red flash + Web Audio alert chime on expiry. Wire into `RecipeCook` with start-timer buttons on steps that have `timer_seconds`.
  - Interface: `normalizeCookTimer(raw: CookTimer, stepLabelByNo: Map<number, string>, index: number): Required<Pick<CookTimer, 'id' | 'label' | 'duration_seconds' | 'mode' | 'ends_at'>> & { step_no: number | null }` normalizes legacy `{step_no, ends_at}` timers on load.
  - Interface: `formatCountdownSigned(totalSeconds: number): string` formats positive/zero as `m:ss` and negative overtime as `-m:ss`.
  - Interface: `CookTimerDock(props: { timers: CookTimer[]; nowMs: number; stepLabelByNo: Map<number, string>; onAddOneMin: (id: string) => void; onRestart: (id: string) => void; onDismiss: (id: string) => void; onRename: (id: string, label: string) => void; onAddCustom: (label: string, seconds: number) => void }): JSX.Element` renders the docked timer rows and `+ Timer` dialog.
  - Finding: Web Audio API chime needs graceful try/catch fallback when autoplay is blocked or unavailable.
  - Finding: Dedupe the expiry chime per timer `id` so it fires once when crossing 0 rather than every 1s tick.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T07 Redesign RecipeSteps into single-step editor with food picker and timer mode
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T03
- **Traces-to:** AC-13, AC-14, AC-16, AC-17
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/food/components/RecipeSteps.tsx` `RecipeSteps`
  - `read`: `frontend/pifitness/src/app/food/components/FoodSearchPicker.tsx` `FoodSearchPicker`
  - `read`: `frontend/pifitness/src/app/food/components/AmountPicker.tsx` `AmountPicker`
- **Detail:** Replace the old inline attach-from-list form in `RecipeSteps.tsx` with a single-step editor view owning its own instruction, ingredient list (with inline qty/unit editing and remove), `+ Search or scan a food` button launching the existing `FoodSearchPicker` + `AmountPicker` modal with persist-at-pick (`POST /api/food/persist`), and a `None | Once | Repeat` timer toggle that shows minutes/seconds inputs only for `Once` or `Repeat`. Keep `secondsToParts` and `partsToSeconds` exported for compatibility and propagate `timer_mode` on saved steps.
  - Interface: `StepIngredientLine` = `{ food_id: number; name: string; qty: number; unit: string; kcalPer100g: number | null }`.
  - Interface: `EditableRecipeStep` = `{ step_no: number; instruction: string; timer_seconds: number | null; timer_mode: 'once' | 'repeat'; foods: StepIngredientLine[] }`.
  - Interface: `RecipeStepEditor(props: { step: EditableRecipeStep; onSave: (step: EditableRecipeStep) => void; onCancel: () => void; onDelete?: () => void }): JSX.Element` renders the focused single-step editor screen.
  - Finding: `FoodSearchPicker` supports search, barcode scan/manual, and suggestions; reuse its `defaultAmount`, `errMsg`, and `FoodPick` types just like `RecipeCreate.tsx:161-190`.
  - Finding: Keep persist-at-pick via `API.food.persistApiFood` so every step food carries a real `food_id` before save.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T08 Redesign RecipeCreate and RecipeEdit around compact steps and derived ingredients
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T07
- **Traces-to:** AC-12, AC-15, AC-17, AC-18, AC-19
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/food/components/RecipeCreate.tsx` `RecipeCreate`, `detailToEditInitial`
  - `modify`: `frontend/pifitness/src/app/food/components/RecipeEdit.tsx` `RecipeEdit`
  - `planned` <- T07 `frontend/pifitness/src/app/food/components/RecipeSteps.tsx` `RecipeStepEditor`
- **Detail:** Redesign `RecipeCreate` so the main screen shows title, yield count/unit, category, nutrition preview (kept per OQ-7), compact step list with edit/remove/reorder (move up/down) controls, dashed `+ Add step`, `Save · N ingredients`, and Delete recipe confirmation in edit mode. Derive the saved `ingredients` array from step foods by summing matching `(food_id, unit)` and keeping different units as separate lines, with no double-entry or "Attach" control. Detect any unassigned ingredients from existing recipes, flag them red in the ingredients list with a non-blocking warning on save, and include them in the save payload so nothing is silently dropped.
  - Finding: `RecipeCreate.tsx:86-113` (`detailToEditInitial`) sets `kcalPer100g: null` for existing recipes, so display `kcal n/a` gracefully when unknown rather than hiding the preview.
  - Finding: Keep `buildSavePayload` producing the existing `SaveRecipeRequest` shape so backend aggregation and snapshot semantics stay unchanged.
  - Finding: Keep `RecipeEdit` handling load/error states and passing `edit` initial state (including any unassigned existing ingredients) into `RecipeCreate`.
  - Finding: Token-only Tailwind classes, >=44px touch targets, bottom nav remains visible on capture and step-edit screens.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
