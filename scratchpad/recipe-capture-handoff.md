# Handoff: Recipe Creation Capture Data & Cook/Follow Utilization

**Audience:** agent wiring up a new UI for the recipe capture step.  
**Source of truth:** backend contract (`backend/pifitness/food/schemas.py`), frontend contract (`frontend/pifitness/src/lib/types/food-contract.ts`), query layer (`backend/pifitness/food/queries.py`), router (`backend/pifitness/food/router.py`), and UI components (`frontend/pifitness/src/app/food/components/RecipeCreate.tsx`, `RecipeCook.tsx`, `RecipeSteps.tsx`).  
**Feature:** `010-005` (Recipe Box). Recipe creation is a mode inside Recipe Box, **not** a top-level tab.

---

## 1. What is collected at the recipe capture (create) step

The capture UI is `RecipeCreate.tsx`. It builds a `SaveRecipeRequest` and POSTs to `POST /api/food/recipes`. Every captured field:

| Field | Type | Constraints | Notes |
|---|---|---|---|
| `title` | string | required, trimmed | Recipe display name. Also becomes the `name` on the snapshot `food.foods` row. |
| `category` | `RecipeCategory` | required | One of: `Breakfast`, `Lunch`, `Dinner`, `Side`, `Dessert`, `Drink`. (`Appetizer` was removed per OQ-1.) Default in UI: `Dinner`. |
| `servings_count` | number | required, `> 0` | Yield count. Default in UI: `4`. |
| `serving_unit` | string | required, non-empty | Yield unit label, e.g. `slice`, `serving`, `cup`. Default in UI: `serving`. Stored on both `food.recipes` and the snapshot `food.foods.serving_unit`. |
| `ingredients[]` | list | required, `min_length=1` | The predefined ingredient list. Each line: `{ food_id, qty, unit }`; `name` is read-side only (server joins `food.foods` on GET detail). Every line must carry a **real** `food_id` — obtained up front via `POST /api/food/persist` (persist-at-pick, OQ-3/T12) so abandonment writes nothing to recipe tables. |
| `steps[]` | list | optional | Each step: `{ step_no (>=1), instruction (string), timer_seconds (number\|null, >=0), foods[] }`. `foods[]` entries are a subset of the recipe ingredient lines: `{ food_id, qty, unit }` and must reference `food_id`s present in the recipe ingredient list (server-enforced). Empty `steps` is legal (capture can save with no steps). |

### Capture flow (UI → server)
1. User picks a food via the shared `FoodSearchPicker` (imported once, never duplicated across Diary / recipe-step add / recipe logging).
2. On pick, the flow calls `POST /api/food/persist` (persist-at-pick) to resolve/ensure a real `food_id` for the ingredient line (`OQ-3`, `T12`).
3. User enters qty + unit via `AmountPicker` (shared amount picker).
4. User may add steps via `RecipeSteps`, assigning each step an instruction, optional timer, and portion lines drawn from the ingredient list.
5. On save, `buildSavePayload` maps session lines to `RecipeIngredient[]` and posts `SaveRecipeRequest` to `POST /api/food/recipes`.

### Validation guardrails (server + Pydantic mirror)
- At least one ingredient; `servings_count > 0`; non-empty `serving_unit`.
- Every step's `foods[].food_id` must be in the recipe ingredient list (`test_save_recipe_rejects_step_food_outside_ingredient_list`).
- Ingredient `qty > 0`.


---

## 2. What the server does with it (save semantics)

`save_recipe()` in `backend/pifitness/food/queries.py`:

1. **Validates** the payload (`_validate_recipe_payload`).
2. **Aggregates ingredient nutrients server-side** (`_snapshot_and_grams_per_unit`): gram-weights each ingredient line, sums total convertible grams, computes per-100g combined nutrients (`kcal_per_100g`, `protein_g`, `fat_g`, `carbs_g`, `fiber_g`, `sugars_g`, `sodium_mg`, `caffeine_mg`). Marks `needs_review`/`reason` if any ingredient has partial/unreported nutrients or is unconvertible.
3. **Derives grams-per-unit (OQ-2)** = total convertible ingredient grams / `servings_count`, written to `food.foods.serving_size` with the recipe's `serving_unit` label. This is why logging `3 pancake` "just works" later.
4. **Snapshots** the combined nutrients + title into a new `food.foods` row with `source='recipe'` (`_RECIPE_SOURCE`). This row is **frozen at write time** — later ingredient edits never rewrite diary history for previously logged servings (`OQ-3`).
5. **Inserts** `food.recipes` (`title, category, food_id, servings_count, serving_unit`) returning `recipe_id`.
6. **Inserts** `food.recipe_ingredients` (`recipe_id, food_id, qty, unit`) in one batched INSERT.
7. **Inserts** `food.recipe_steps` + `food.recipe_step_foods` in one batched INSERT per step (`ON CONFLICT ... DO NOTHING` on `(recipe_id, step_id, food_id, unit)`).
8. Returns a `RecipeSummary` (`recipe_id, title, category, times_prepared`).


---

## 3. Database tables involved (recipe domain)

| Table | Key columns | Purpose |
|---|---|---|
| `food.recipes` | `recipe_id PK`, `title`, `category`, `times_prepared`, `food_id FK`, `is_deleted`, `deleted_at`, `created_at`, `servings_count`, `serving_unit` | Recipe header. |
| `food.recipe_ingredients` | `recipe_id FK`, `ingredient_id PK`, `food_id FK`, `qty`, `unit` | Predefined ingredient list (one row per line). |
| `food.recipe_steps` | `step_id PK`, `recipe_id FK`, `step_no`, `instruction`, `timer_seconds` | Ordered step list (unique on `recipe_id, step_no`). |
| `food.recipe_step_foods` | `recipe_id FK`, `step_id FK`, `food_id FK`, `qty`, `unit` | Portion lines attached to a step (unique on `recipe_id, step_id, food_id, unit`). |
| `food.foods` | `food_id PK`, `name`, `source='recipe'`, nutrient cols, `serving_size`, `serving_unit`, `needs_review`, `review_reason`, `is_deleted` | The frozen snapshot food row created at save. |
| `food.recipe_cook_states` | `recipe_id`, `checked_steps`, `checked_foods`, `timers`, `updated_at` | Active cook session (see section 4). |

Foreign keys: ingredient/step/step-food `food_id` → `food.foods.food_id`; recipe tables' `recipe_id` → `food.recipes.recipe_id`.

---

## 4. How the data is used when following (cooking) a recipe

`RecipeCook.tsx` hydrates and drives a cook session:

- **Load:** `GET /api/food/recipes/{recipe_id}` → `RecipeDetail` (full recipe: header + ingredients + steps with names). `GET /api/food/recipes/{recipe_id}/cook` → `CookState` (empty lists = no active session).
- **Cook state (mutable during the session):**
  - `checked_steps: number[]` — completed step numbers.
  - `checked_foods: CookFoodCheck[]` — `{ step_no, food_id, unit }` per checked ingredient line inside a step.
  - `timers: CookTimer[]` — `{ step_no, ends_at }` absolute ISO-8601 deadlines (countdown derives from the deadline, never a local tick).
- **Persist during session:** `PUT /api/food/recipes/{recipe_id}/cook` with `CookStateUpdate` (full replace of the session). Survives sleep/screen-off.
- **Clear/discard:** `DELETE /api/food/recipes/{recipe_id}/cook` (idempotent).
- **Complete:** `POST /api/food/recipes/{recipe_id}/complete` → `RecipeSummary`; bumps `times_prepared += 1` and clears the cook session (`AC-6`). Confirm-no-undo dialog in UI.

The cook UI renders per-step: instruction, timer (start/done), and a checkbox list of that step's ingredient foods (`{ name } — {qty} {unit}`), striking through checked items. Red flash until Done; wake-lock held.

---

## 5. What might need to change in the "recipe capture" step (for the new UI wireframe)

Current capture surface (`RecipeCreate.tsx`) and constraints to keep in mind:

- **Categories are fixed** (`Breakfast|Lunch|Dinner|Side|Dessert|Drink`). If the new UI wants a different category set, that's a contract/schema change (schemas.py `RecipeCategory`, food-contract.ts `RecipeCategory`, plus the DB `category` column and OQ-1).
- **Ingredients require a real `food_id` up front** via persist-at-pick (`POST /api/food/persist`). The new UI must keep that call (or abandonment semantics change). `name` is read-side only — the UI shows ingredient names but never sends them on write.
- **Steps are optional at save** (`steps: []` default). If the new UI makes steps required, that's a validation change in `_validate_recipe_payload` + Pydantic `SaveRecipeRequest` (currently `steps` defaults to `[]`, ingredients `min_length=1`).
- **Servings/unit drive grams-per-unit** (`OQ-2`). The capture UI must collect both `servings_count` and `serving_unit`; the server derives `serving_size` on the snapshot food row. If the new UI changes how yield is expressed, the grams-per-unit derivation is affected.
- **Snapshot immutability (OQ-3):** once saved, editing a recipe rewrites the snapshot food row wholesale (update_recipe re-snapshots). Diary history for already-logged servings is preserved because it reads from the entry snapshot, not the food row.
- **Soft-delete:** deleting a recipe soft-deletes both `food.recipes` row and its `source='recipe'` food row; diary snapshots survive.
- **UI conventions:** token-only classes, 44px touch targets, thumb-zone/mobile-first (see `docs/UI_PRINCIPLES.md`). `AmountPicker`, `FoodSearchPicker`, `Section`, `EmptyBox`, `ErrorBox` are shared, reusable components.

### Suggested areas to probe with the human before finalizing the wireframe
1. Does the new capture UI need to support editing existing recipes (edit mode reuses `RecipeCreate` with `edit` prop + `PUT /recipes/{id}`)?
2. Should steps become mandatory at capture, or stay optional?
3. Any new category values beyond the six `OQ-1` categories?
4. Any change to the yield expression (servings_count + serving_unit) or to grams-per-unit derivation?
5. Should persist-at-pick (`POST /api/food/persist`) remain the mechanism for resolving `food_id`s at capture time?

---

**Files to reference when implementing:**  
`backend/pifitness/food/schemas.py` (models), `backend/pifitness/food/queries.py` (`save_recipe`, `update_recipe`, `get_recipe`, `complete_recipe`), `backend/pifitness/food/router.py` (endpoints), `frontend/pifitness/src/lib/types/food-contract.ts` (TS contracts), `frontend/pifitness/src/app/food/components/RecipeCreate.tsx` (capture UI), `frontend/pifitness/src/app/food/components/RecipeCook.tsx` (cook UI), `docs/data/schema.generated.md` (recipe tables).


