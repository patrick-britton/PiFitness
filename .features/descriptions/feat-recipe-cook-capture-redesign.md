---
feature-id: feat-recipe-cook-capture-redesign
title: Recipe cook and capture redesign
category: Enhancement
created: 2026-12-23
---

# Feature: Recipe cook and capture redesign

## 1. Problem
- Following a recipe works but feels clunky: two levels of checkboxes, a card for every step, small text for a propped-up phone, and timers you can lose sight of.
- Creating and editing a recipe is one very long screen. Ingredients are added in one place and then attached to steps again in another.
- The only user is me. These changes apply to **every recipe**. Pancakes is only the example in the reference screenshots.

## 2. What Good Looks Like

Layout reference: the four screenshots in `.features/design_reference/`.

### Cooking
- B1: I see one step at a time, large enough to read from a distance, with its full instruction, its ingredients and amounts, and a short preview of the next step. The last step says it is the last.
- B2: A progress indicator shows my position and works for any number of steps.
- B3: I tap an ingredient row to mark it added, and tap again to undo.
- B4: I move on only by tapping "Done, next step". Checking the last ingredient does not advance the screen. I can also go back to earlier steps.
- B5: On the last step, "Finish recipe" completes the recipe, keeping today's confirmation.
- B6: A step with a timer shows a button to start it, using that step's duration.
- B7: All running timers show as compact rows docked at the bottom, on every step. Each has a name, time remaining and its own control.
- B8: Several timers run independently, including more than one from the same step.
- B9: A finished timer's row is clearly highlighted until I act on it. A repeat timer can be restarted with one tap.
- B10: I can add a one-off timer, with a name and duration, that belongs to no step.
- B11: Checked ingredients, position and timers survive the screen sleeping or leaving and returning. The screen stays awake while cooking.

### Capture (create and edit)
- B12: The main screen shows title, yield amount, yield unit, category and a compact list of steps.
- B13: Tapping a step, or "Add step", opens a single-step screen with the instruction, that step's ingredients (amount and unit) and the timer setting.
- B14: I add a food from inside the step, using the existing search, barcode (scan or manual) and suggestions.
- B15: The recipe's ingredient list builds itself from the steps. I never enter an ingredient twice or use an "Attach" control.
- B16: A step's timer can be None, Once or Repeat. Choosing Once or Repeat lets me set the duration.
- B17: I can edit, remove and reorder steps.
- B18: Existing recipes open and cook correctly, and editing one never silently drops an ingredient.
- B19: Delete recipe is still available when editing.

## 3. Out of Scope
- Diary, Foods, Tri-Tip and the recipe list screen.
- Nutrition calculation, grams-per-unit derivation and snapshot behavior.
- The set of categories.
- Automatically advancing steps or automatically restarting timers.

## 4. Known Context (optional)
- Screens: `RecipeCreate.tsx` (create and edit), `RecipeSteps.tsx`, `RecipeCook.tsx`. Mobile first.
- Screenshots show layout and hierarchy, not literal content or styling. Follow `docs/UI_PRINCIPLES.md` (token-only classes, 44px touch targets) and reuse `FoodSearchPicker` and `AmountPicker`.
- Text such as "Flip each side", "Pan 1, side 2" and "Warm oven" is example content. Do not hard-code it.
- Keep persist-at-pick (`POST /api/food/persist`).
- The ingredient list can likely be totalled from step foods on the client, keeping the current save request. The same food in different units needs a defined rule.
- Likely contract and database changes:
  - Steps need a timer mode (`once` or `repeat`) alongside `timer_seconds`. Existing timers should default to `once`.
  - `CookTimer` is `{step_no, ends_at}`. It needs an `id` and `label`, `step_no` must be optional, and a restart needs the duration.
  - Active cook sessions saved in the old shape should not break.
- Current position may be derivable from `checked_steps`.
- The mockups omit some states the design must cover: long instructions, many ingredients, many timers (the dock must not push the step off screen), empty and error states.

## 5. Open Questions (optional)
- Where do ingredients that belong to no step live? Proposed: an "Other ingredients" group on the capture screen, also shown when cooking.
- Steps stay optional today. What should cooking show for a recipe with no steps?
- Should a finished timer also flash red as it does now, play a sound, or only highlight its row?
- How are timers named? Proposed: default from the step, with the option to rename. Should two-sided cooking be tracked (side 1, side 2) or is a plain restart enough?
- Should the bottom navigation be hidden while cooking and editing, as in the mockups?
- Should the nutrition preview stay on the capture screen? The mockups leave it out.
