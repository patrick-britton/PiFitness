/**
 * RecipeCreate - focused recipe capture and edit screen.
 * Main screen shows title, yield count/unit, category, nutrition preview,
 * compact step list (edit / reorder up-down / remove), dashed "+ Add step",
 * red-flagged unassigned ingredients from existing recipes, "Save · N ingredients",
 * and Delete recipe confirmation in edit mode. Ingredients are derived from
 * step foods by summing matching (food_id, unit) pairs.
 */
'use client';

import { useCallback, useMemo, useState } from 'react';
import { API } from '../../../lib/api-client';
import { previewKcal } from '../../../lib/food-units';
import type {
  RecipeCategory,
  RecipeDetail,
  RecipeIngredient,
  RecipeStep,
  RecipeSummary,
  SaveRecipeRequest,
} from '../../../lib/types/food-contract';
import { errMsg } from './FoodSearchPicker';
import {
  RecipeStepEditor,
  type EditableRecipeStep,
} from './RecipeSteps';
import { EmptyBox, ErrorBox, Section } from './food-ui';

export const RECIPE_CATEGORIES: RecipeCategory[] = [
  'Breakfast', 'Lunch', 'Dinner', 'Side', 'Dessert', 'Drink',
];

/** One session ingredient line - every line carries a real food_id. */
export interface SessionIngredient {
  food_id: number;
  name: string;
  qty: number;
  unit: string;
  kcalPer100g: number | null;
}

function foodUnitKey(foodId: number, unit: string): string {
  return `${foodId}|${unit.trim()}`;
}

export function previewTotals(
  lines: Pick<SessionIngredient, 'qty' | 'unit' | 'kcalPer100g'>[],
): { perLines: (number | null)[]; total: number | null } {
  const perLines = lines.map((l) => previewKcal(l.kcalPer100g, l.qty, l.unit));
  const known = perLines.filter((v): v is number => v != null);
  return { perLines, total: known.length > 0 ? known.reduce((a, b) => a + b, 0) : null };
}

/**
 * Derive recipe-level ingredient lines from step foods plus any unassigned
 * legacy ingredients, summing only matching (food_id, unit) pairs.
 */
export function aggregateRecipeIngredients(
  steps: EditableRecipeStep[],
  unassigned: SessionIngredient[] = [],
): SessionIngredient[] {
  const map = new Map<string, SessionIngredient>();
  const addLine = (line: SessionIngredient) => {
    const key = foodUnitKey(line.food_id, line.unit);
    const existing = map.get(key);
    if (existing) {
      existing.qty += line.qty;
      if (existing.kcalPer100g == null && line.kcalPer100g != null) {
        existing.kcalPer100g = line.kcalPer100g;
      }
    } else {
      map.set(key, { ...line, unit: line.unit.trim() });
    }
  };
  for (const step of steps) {
    for (const food of step.foods) {
      addLine(food);
    }
  }
  for (const extra of unassigned) {
    addLine(extra);
  }
  return Array.from(map.values());
}

/** Detect ingredients in an existing recipe that are not referenced by any step. */
export function findUnassignedIngredients(
  ingredients: SessionIngredient[],
  steps: EditableRecipeStep[],
): SessionIngredient[] {
  const usedKeys = new Set<string>();
  for (const step of steps) {
    for (const food of step.foods) {
      usedKeys.add(foodUnitKey(food.food_id, food.unit));
    }
  }
  return ingredients.filter((ing) => !usedKeys.has(foodUnitKey(ing.food_id, ing.unit)));
}

export function buildSavePayload(args: {
  title: string;
  category: RecipeCategory;
  servingsCount: number;
  servingUnit: string;
  lines: SessionIngredient[];
  steps?: RecipeStep[];
}): SaveRecipeRequest {
  const ingredients: RecipeIngredient[] = args.lines.map((l) => ({
    food_id: l.food_id, qty: l.qty, unit: l.unit,
  }));
  return {
    title: args.title.trim(),
    category: args.category,
    ingredients,
    servings_count: args.servingsCount,
    serving_unit: args.servingUnit.trim(),
    steps: args.steps ?? [],
  };
}

export interface RecipeEditInitial {
  recipeId: number;
  title: string;
  category: RecipeCategory;
  servingsCount: number;
  servingUnit: string;
  lines: SessionIngredient[];
  steps: RecipeStep[];
  editableSteps?: EditableRecipeStep[];
  unassigned?: SessionIngredient[];
}

/** Convert a RecipeDetail into edit-mode initial values (names may be null -> fallback). */
export function detailToEditInitial(
  detail: Pick<
    RecipeDetail,
    'recipe_id' | 'title' | 'category' | 'servings_count' | 'serving_unit'
      | 'ingredients' | 'steps'
  >,
): RecipeEditInitial {
  const nameById = new Map<number, string>();
  const lines: SessionIngredient[] = detail.ingredients.map((l) => {
    const name = l.name ?? `Food #${l.food_id}`;
    nameById.set(l.food_id, name);
    return {
      food_id: l.food_id,
      name,
      qty: l.qty,
      unit: l.unit,
      kcalPer100g: null,
    };
  });

  const editableSteps: EditableRecipeStep[] = detail.steps.map((s) => ({
    step_no: s.step_no,
    instruction: s.instruction,
    timer_seconds: s.timer_seconds,
    timer_mode: s.timer_mode === 'repeat' ? 'repeat' : 'once',
    foods: s.foods.map((f) => ({
      food_id: f.food_id,
      name: f.name ?? nameById.get(f.food_id) ?? `Food #${f.food_id}`,
      qty: f.qty,
      unit: f.unit,
      kcalPer100g: null,
    })),
  }));

  const unassigned = findUnassignedIngredients(lines, editableSteps);

  return {
    recipeId: detail.recipe_id,
    title: detail.title,
    category: detail.category,
    servingsCount: detail.servings_count ?? 1,
    servingUnit: detail.serving_unit ?? 'serving',
    lines,
    steps: detail.steps.map((s) => ({
      step_no: s.step_no,
      instruction: s.instruction,
      timer_seconds: s.timer_seconds,
      timer_mode: s.timer_mode === 'repeat' ? 'repeat' : 'once',
      foods: s.foods.map((f) => ({ food_id: f.food_id, qty: f.qty, unit: f.unit })),
    })),
    editableSteps,
    unassigned,
  };
}

function renumberSteps(steps: EditableRecipeStep[]): EditableRecipeStep[] {
  return steps.map((s, idx) => ({ ...s, step_no: idx + 1 }));
}

function formatStepTimer(step: EditableRecipeStep): string {
  if (step.timer_seconds == null) return 'No timer';
  const m = Math.floor(step.timer_seconds / 60);
  const s = step.timer_seconds % 60;
  const dur = m > 0 ? `${m}m ${s}s` : `${s}s`;
  return step.timer_mode === 'repeat' ? `${dur} · repeat` : dur;
}

export default function RecipeCreate({ onBack, onSaved, edit }: {
  onBack: () => void;
  onSaved: (saved: RecipeSummary) => void;
  edit?: RecipeEditInitial;
}) {
  const initialSteps: EditableRecipeStep[] = useMemo(() => {
    if (edit?.editableSteps) return edit.editableSteps;
    if (!edit?.steps) return [];
    const nameById = new Map(edit.lines.map((l) => [l.food_id, l.name]));
    return edit.steps.map((s) => ({
      step_no: s.step_no,
      instruction: s.instruction,
      timer_seconds: s.timer_seconds,
      timer_mode: s.timer_mode === 'repeat' ? 'repeat' : 'once',
      foods: s.foods.map((f) => {
        const fid = f.food_id ?? 0;
        return {
          food_id: fid,
          name: nameById.get(fid) ?? `Food #${fid}`,
          qty: f.qty,
          unit: f.unit,
          kcalPer100g: null,
        };
      }),
    }));
  }, [edit]);

  const initialUnassigned: SessionIngredient[] = useMemo(() => {
    if (edit?.unassigned) return edit.unassigned;
    if (!edit) return [];
    return findUnassignedIngredients(edit.lines, initialSteps);
  }, [edit, initialSteps]);

  const [title, setTitle] = useState(edit?.title ?? '');
  const [category, setCategory] = useState<RecipeCategory>(edit?.category ?? 'Dinner');
  const [servingsCount, setServingsCount] = useState(String(edit?.servingsCount ?? 4));
  const [servingUnit, setServingUnit] = useState(edit?.servingUnit ?? 'serving');
  const [steps, setSteps] = useState<EditableRecipeStep[]>(initialSteps);
  const [unassignedPool, setUnassignedPool] = useState<SessionIngredient[]>(initialUnassigned);
  const [editingStepIdx, setEditingStepIdx] = useState<number | 'new' | null>(null);

  const [saveErr, setSaveErr] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [confirmDelete, setConfirmDelete] = useState(false);

  // Any pool ingredient still not assigned to any step is flagged red.
  const unassigned = useMemo(
    () => findUnassignedIngredients(unassignedPool, steps),
    [unassignedPool, steps],
  );

  const derivedLines = useMemo(
    () => aggregateRecipeIngredients(steps, unassigned),
    [steps, unassigned],
  );

  const servingsNum = Number(servingsCount);
  const titleOk = title.trim().length > 0;
  const servingsOk = Number.isFinite(servingsNum) && servingsNum > 0
    && Number.isInteger(servingsNum);
  const unitOk = servingUnit.trim().length > 0;
  const canSave = titleOk && derivedLines.length > 0 && servingsOk && unitOk && !saving;
  const gateMsg = !titleOk ? 'Enter a title.'
    : derivedLines.length === 0 ? 'Add at least one step with an ingredient.'
    : !servingsOk ? 'Servings must be a whole number above zero.'
    : !unitOk ? 'Enter a serving unit label (e.g. slice).'
    : null;

  const { total } = useMemo(() => previewTotals(derivedLines), [derivedLines]);
  const perServing = total != null && servingsOk ? total / servingsNum : null;

  const moveStep = useCallback((idx: number, delta: -1 | 1) => {
    setSteps((prev) => {
      const target = idx + delta;
      if (target < 0 || target >= prev.length) return prev;
      const next = [...prev];
      const [item] = next.splice(idx, 1);
      next.splice(target, 0, item);
      return renumberSteps(next);
    });
  }, []);

  const removeStep = useCallback((idx: number) => {
    setSteps((prev) => renumberSteps(prev.filter((_, i) => i !== idx)));
  }, []);

  const removeUnassigned = useCallback((idx: number) => {
    const target = unassigned[idx];
    if (!target) return;
    const targetKey = foodUnitKey(target.food_id, target.unit);
    setUnassignedPool((prev) => prev.filter((item) => foodUnitKey(item.food_id, item.unit) !== targetKey));
  }, [unassigned]);

  const save = useCallback(async () => {
    if (!canSave) return;
    setSaving(true);
    setSaveErr(null);
    try {
      const payloadSteps: RecipeStep[] = renumberSteps(steps).map((s) => ({
        step_no: s.step_no,
        instruction: s.instruction,
        timer_seconds: s.timer_seconds,
        timer_mode: s.timer_mode,
        foods: s.foods.map((f) => ({ food_id: f.food_id, qty: f.qty, unit: f.unit })),
      }));
      const payload = buildSavePayload({
        title,
        category,
        servingsCount: servingsNum,
        servingUnit,
        lines: derivedLines,
        steps: payloadSteps,
      });
      const saved = edit
        ? await API.food.updateRecipe(edit.recipeId, payload)
        : await API.food.saveRecipe(payload);
      onSaved(saved);
    } catch (e) {
      setSaveErr(errMsg(e));
    } finally {
      setSaving(false);
    }
  }, [canSave, steps, title, category, servingsNum, servingUnit, derivedLines, edit, onSaved]);

  const remove = useCallback(async () => {
    if (!edit || deleting) return;
    setDeleting(true);
    setSaveErr(null);
    try {
      await API.food.deleteRecipe(edit.recipeId);
      onBack();
    } catch (e) {
      setSaveErr(errMsg(e));
    } finally {
      setDeleting(false);
      setConfirmDelete(false);
    }
  }, [edit, deleting, onBack]);

  // Step editor sub-screen (bottom nav stays visible per design).
  if (editingStepIdx !== null) {
    const isNew = editingStepIdx === 'new';
    const targetStep: EditableRecipeStep = isNew
      ? {
          step_no: steps.length + 1,
          instruction: '',
          timer_seconds: null,
          timer_mode: 'once',
          foods: [],
        }
      : steps[editingStepIdx];

    return (
      <RecipeStepEditor
        step={targetStep}
        onCancel={() => setEditingStepIdx(null)}
        onDelete={isNew ? undefined : () => {
          removeStep(editingStepIdx);
          setEditingStepIdx(null);
        }}
        onSave={(savedStep) => {
          setSteps((prev) => {
            if (isNew) return renumberSteps([...prev, savedStep]);
            return renumberSteps(prev.map((s, i) => (i === editingStepIdx ? savedStep : s)));
          });
          setEditingStepIdx(null);
        }}
      />
    );
  }

  const previewText = total == null
    ? 'Nutrition preview: kcal n/a'
    : perServing != null
      ? `Approx ${Math.round(total)} kcal total (${Math.round(perServing)} kcal / ${servingUnit.trim() || 'serving'})`
      : `Approx ${Math.round(total)} kcal total`;

  return (
    <div className="space-y-4" data-testid="recipe-create">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <button type="button" onClick={onBack}
          className="rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-3 py-2 min-h-[44px] text-sm font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
          ← Recipes
        </button>
        <h2 className="flex-1 text-center text-base font-semibold text-gray-900 dark:text-white">
          {edit ? 'Edit recipe' : 'Create recipe'}
        </h2>
        <span className="w-16" aria-hidden="true" />
      </div>

      {/* Details + nutrition preview */}
      <Section title="Details">
        <div className="space-y-3 rounded-xl border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4">
          <div>
            <label className="block text-sm font-medium text-gray-700 dark:text-gray-200" htmlFor="recipe-title">Title</label>
            <input id="recipe-title" value={title} onChange={(e) => setTitle(e.target.value)}
              placeholder="e.g. Pancakes" autoComplete="off"
              className="mt-1 w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white focus:outline-none focus:ring-2 focus:ring-blue-500" />
          </div>
          <div className="grid grid-cols-3 gap-2">
            <div>
              <label className="block text-xs font-medium text-gray-700 dark:text-gray-200" htmlFor="recipe-servings">Yield</label>
              <input id="recipe-servings" type="number" inputMode="numeric" min={1} step={1} value={servingsCount}
                onChange={(e) => setServingsCount(e.target.value)}
                className="mt-1 w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-2.5 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white" />
            </div>
            <div>
              <label className="block text-xs font-medium text-gray-700 dark:text-gray-200" htmlFor="recipe-unit">Unit</label>
              <input id="recipe-unit" value={servingUnit} onChange={(e) => setServingUnit(e.target.value)}
                placeholder="slice" autoComplete="off"
                className="mt-1 w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-2.5 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white" />
            </div>
            <div>
              <label className="block text-xs font-medium text-gray-700 dark:text-gray-200" htmlFor="recipe-category">Category</label>
              <select id="recipe-category" value={category}
                onChange={(e) => setCategory(e.target.value as RecipeCategory)}
                className="mt-1 w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-2 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white">
                {RECIPE_CATEGORIES.map((c) => <option key={c} value={c}>{c}</option>)}
              </select>
            </div>
          </div>
          <p className="rounded-md bg-gray-50 dark:bg-gray-900/60 px-3 py-2 text-xs text-gray-600 dark:text-gray-300" aria-live="polite">
            {previewText}
          </p>
        </div>
      </Section>

      {/* Compact step list */}
      <Section title={`Steps (${steps.length})`}>
        <div className="space-y-2">
          {steps.length === 0 ? (
            <EmptyBox title="No steps yet" message="Add a step to write instructions, attach ingredients, and set a timer." />
          ) : (
            <ol className="space-y-2" aria-label="Recipe steps">
              {steps.map((step, idx) => (
                <li key={`${step.step_no}-${idx}`}
                  className="rounded-xl border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-3 space-y-2">
                  <div className="flex items-start justify-between gap-2">
                    <div className="min-w-0 flex-1">
                      <p className="text-sm font-semibold text-gray-900 dark:text-white">
                        Step {idx + 1}
                      </p>
                      <p className="text-sm text-gray-700 dark:text-gray-200 break-words">
                        {step.instruction}
                      </p>
                      <p className="mt-1 text-xs text-gray-500 dark:text-gray-400">
                        {formatStepTimer(step)} · {step.foods.length} ingredient{step.foods.length === 1 ? '' : 's'}
                      </p>
                    </div>
                  </div>
                  <div className="flex flex-wrap items-center gap-1.5">
                    <button type="button" onClick={() => setEditingStepIdx(idx)}
                      aria-label={`Edit step ${idx + 1}`}
                      className="rounded-md border border-gray-300 dark:border-gray-600 px-3 py-1.5 min-h-[44px] text-xs font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50">
                      Edit
                    </button>
                    <button type="button" disabled={idx === 0}
                      onClick={() => moveStep(idx, -1)}
                      aria-label={`Move step ${idx + 1} up`}
                      className="rounded-md border border-gray-300 dark:border-gray-600 px-3 py-1.5 min-h-[44px] text-xs font-medium text-gray-700 dark:text-gray-200 disabled:opacity-40 hover:bg-gray-50 dark:hover:bg-gray-700/50">
                      ↑
                    </button>
                    <button type="button" disabled={idx === steps.length - 1}
                      onClick={() => moveStep(idx, 1)}
                      aria-label={`Move step ${idx + 1} down`}
                      className="rounded-md border border-gray-300 dark:border-gray-600 px-3 py-1.5 min-h-[44px] text-xs font-medium text-gray-700 dark:text-gray-200 disabled:opacity-40 hover:bg-gray-50 dark:hover:bg-gray-700/50">
                      ↓
                    </button>
                    <button type="button" onClick={() => removeStep(idx)}
                      aria-label={`Remove step ${idx + 1}`}
                      className="ml-auto rounded-md border border-gray-300 dark:border-gray-600 px-3 py-1.5 min-h-[44px] text-xs font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50">
                      Remove
                    </button>
                  </div>
                </li>
              ))}
            </ol>
          )}

          <button type="button"
            onClick={() => setEditingStepIdx('new')}
            className="w-full rounded-xl border border-dashed border-blue-400 dark:border-blue-600 bg-blue-50/40 dark:bg-blue-900/15 px-4 py-3 min-h-[48px] text-sm font-semibold text-blue-700 dark:text-blue-300 hover:bg-blue-50 dark:hover:bg-blue-900/30 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
            + Add step
          </button>
        </div>
      </Section>

      {/* Flagged unassigned ingredients from existing recipes */}
      {unassigned.length > 0 && (
        <Section title={`Unassigned ingredients (${unassigned.length})`}>
          <div className="space-y-2 rounded-xl border border-red-300 dark:border-red-700 bg-red-50/70 dark:bg-red-900/20 p-3">
            <p className="text-xs text-red-800 dark:text-red-200" role="alert">
              These existing ingredients are not assigned to a step. They will still be saved unless removed.
            </p>
            <ul className="space-y-1.5" aria-label="Unassigned ingredients">
              {unassigned.map((ing, idx) => (
                <li key={`${ing.food_id}-${ing.unit}-${idx}`}
                  className="flex items-center justify-between gap-2 rounded-md border border-red-200 dark:border-red-800 bg-white dark:bg-gray-800 px-3 py-2 text-sm">
                  <span className="min-w-0 truncate text-red-700 dark:text-red-300 font-medium">
                    {ing.name} — {ing.qty} {ing.unit}
                  </span>
                  <button type="button" onClick={() => removeUnassigned(idx)}
                    aria-label={`Remove unassigned ${ing.name}`}
                    className="rounded-md border border-red-300 dark:border-red-700 px-2.5 py-1 min-h-[44px] text-xs font-medium text-red-700 dark:text-red-300">
                    Remove
                  </button>
                </li>
              ))}
            </ul>
          </div>
        </Section>
      )}

      {/* Save footer */}
      <div className="space-y-2 pt-1">
        {gateMsg != null && <p className="text-xs text-gray-500 dark:text-gray-400" role="status">{gateMsg}</p>}
        {saveErr != null && <ErrorBox label="Save recipe" message={saveErr} />}
        <button type="button" onClick={() => void save()} disabled={!canSave}
          className="w-full rounded-lg bg-blue-600 hover:bg-blue-700 px-4 py-3 min-h-[48px] text-sm font-semibold text-white disabled:opacity-50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
          {saving
            ? 'Saving…'
            : `Save · ${derivedLines.length} ingredient${derivedLines.length === 1 ? '' : 's'}`}
        </button>
      </div>

      {edit && (
        <div className="space-y-2 border-t border-gray-200 dark:border-gray-700 pt-4">
          <button type="button" onClick={() => setConfirmDelete(true)} disabled={deleting}
            className="rounded-md border border-red-300 dark:border-red-700 px-4 py-2 min-h-[44px] text-sm font-medium text-red-700 dark:text-red-300 hover:bg-red-50 dark:hover:bg-red-900/20 disabled:opacity-50 focus:outline-none focus-visible:ring-2 focus-visible:ring-red-500">
            Delete recipe
          </button>
        </div>
      )}

      {confirmDelete && edit && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4" role="dialog" aria-modal="true" aria-label="Delete recipe">
          <div className="w-full max-w-md space-y-3 rounded-lg bg-white dark:bg-gray-800 p-4 shadow-xl">
            <h3 className="text-base font-semibold text-gray-900 dark:text-white">
              Delete {edit.title || 'recipe'}?
            </h3>
            <p className="text-sm text-gray-700 dark:text-gray-200">
              This hides the recipe from the box and diary search. There is no undo.
            </p>
            <div className="flex gap-2">
              <button type="button" disabled={deleting}
                onClick={() => setConfirmDelete(false)}
                className="flex-1 rounded-md border border-gray-300 dark:border-gray-600 px-4 py-2 min-h-[44px] text-sm text-gray-700 dark:text-gray-300 disabled:opacity-50">
                Cancel
              </button>
              <button type="button" disabled={deleting} onClick={() => void remove()}
                className="flex-1 rounded-md bg-red-600 hover:bg-red-700 px-4 py-2 min-h-[44px] text-sm font-medium text-white disabled:opacity-50">
                {deleting ? 'Deleting…' : 'Yes, delete'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
