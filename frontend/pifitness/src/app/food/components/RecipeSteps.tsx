/**
 * RecipeSteps - focused single-step editor for recipe capture and editing.
 * Owns its own instruction, ingredient lines (inline qty/unit edit + remove),
 * "+ Search or scan a food" modal reusing FoodSearchPicker + AmountPicker with
 * persist-at-pick (POST /api/food/persist), and a None | Once | Repeat timer
 * toggle. Token-only classes, >=44px touch targets.
 */
'use client';

import { useCallback, useState } from 'react';
import { API } from '../../../lib/api-client';
import type { RecipeStep, TimerMode } from '../../../lib/types/food-contract';
import AmountPicker, { type Amount } from './AmountPicker';
import FoodSearchPicker, {
  defaultAmount,
  errMsg,
  type FoodPick,
} from './FoodSearchPicker';
import type { SessionIngredient } from './RecipeCreate';
import { ErrorBox } from './food-ui';

export const DEFAULT_STEP_SECONDS = 60;

/** Split integer seconds into minute/second inputs (clamped, finite). */
export function secondsToParts(total: number): { minutes: number; seconds: number } {
  const t = Number.isFinite(total) && total > 0 ? Math.floor(total) : 0;
  return { minutes: Math.floor(t / 60), seconds: t % 60 };
}

/** Combine minute/second inputs into integer seconds (null when disabled). */
export function partsToSeconds(enabled: boolean, minutes: unknown, seconds: unknown): number | null {
  if (!enabled) return null;
  const m = Number(minutes);
  const s = Number(seconds);
  const mm = Number.isFinite(m) && m > 0 ? Math.floor(m) : 0;
  const ss = Number.isFinite(s) && s > 0 ? Math.floor(s) : 0;
  return mm * 60 + ss;
}

export interface StepIngredientLine {
  food_id: number;
  name: string;
  qty: number;
  unit: string;
  kcalPer100g: number | null;
}

export interface EditableRecipeStep {
  step_no: number;
  instruction: string;
  timer_seconds: number | null;
  timer_mode: TimerMode;
  foods: StepIngredientLine[];
}

type TimerChoice = 'none' | 'once' | 'repeat';

export interface RecipeStepEditorProps {
  step: EditableRecipeStep;
  onSave: (step: EditableRecipeStep) => void;
  onCancel: () => void;
  onDelete?: () => void;
}

/** Focused single-step editor view used by RecipeCreate and RecipeEdit. */
export function RecipeStepEditor({ step, onSave, onCancel, onDelete }: RecipeStepEditorProps) {
  const initialChoice: TimerChoice = step.timer_seconds == null
    ? 'none'
    : step.timer_mode === 'repeat'
      ? 'repeat'
      : 'once';
  const initialParts = step.timer_seconds != null
    ? secondsToParts(step.timer_seconds)
    : secondsToParts(DEFAULT_STEP_SECONDS);

  const [instruction, setInstruction] = useState(step.instruction);
  const [foods, setFoods] = useState<StepIngredientLine[]>(step.foods);
  const [timerChoice, setTimerChoice] = useState<TimerChoice>(initialChoice);
  const [minutes, setMinutes] = useState(String(initialParts.minutes));
  const [seconds, setSeconds] = useState(String(initialParts.seconds));
  const [formErr, setFormErr] = useState<string | null>(null);

  // Picker modal state
  const [pickerOpen, setPickerOpen] = useState(false);
  const [confirmPick, setConfirmPick] = useState<FoodPick | null>(null);
  const [confirmName, setConfirmName] = useState('');
  const [confirmAmount, setConfirmAmount] = useState<Amount>({ qty: 100, unit: 'g' });
  const [persisting, setPersisting] = useState(false);
  const [persistErr, setPersistErr] = useState<string | null>(null);

  const onPickFood = useCallback((pick: FoodPick) => {
    const def = defaultAmount(pick);
    setConfirmPick(pick);
    setConfirmName(pick.name);
    setConfirmAmount({ qty: def.qty, unit: def.unit });
    setPersistErr(null);
  }, []);

  const addPickedFood = useCallback(async () => {
    if (!confirmPick || persisting) return;
    const name = confirmName.trim();
    const qty = Number(confirmAmount.qty);
    const unit = String(confirmAmount.unit ?? '').trim();
    if (!name || !Number.isFinite(qty) || qty <= 0 || !unit) {
      setPersistErr(!name ? 'Name is required.' : !unit ? 'Unit is required.' : 'Quantity must be above zero.');
      return;
    }
    setPersisting(true);
    setPersistErr(null);
    try {
      let foodId = confirmPick.food_id;
      if (foodId == null) {
        if (!confirmPick.payload) {
          setPersistErr('This pick cannot be saved — pick another result.');
          return;
        }
        const key = confirmPick.payload.provider === 'usda' ? 'usda_payload' : 'off_payload';
        const res = await API.food.persistApiFood({
          [key]: { ...confirmPick.payload, name },
        });
        foodId = res.food_id;
      }
      setFoods((prev) => [
        ...prev,
        {
          food_id: foodId as number,
          name,
          qty,
          unit,
          kcalPer100g: confirmPick.kcalPer100g,
        },
      ]);
      setConfirmPick(null);
      setPickerOpen(false);
    } catch (error) {
      setPersistErr(errMsg(error));
    } finally {
      setPersisting(false);
    }
  }, [confirmAmount, confirmName, confirmPick, persisting]);

  const updateFoodQty = useCallback((index: number, raw: string) => {
    const parsed = Number(raw);
    setFoods((prev) => prev.map((f, i) => (i === index ? { ...f, qty: parsed } : f)));
  }, []);

  const updateFoodUnit = useCallback((index: number, unit: string) => {
    setFoods((prev) => prev.map((f, i) => (i === index ? { ...f, unit } : f)));
  }, []);

  const removeFood = useCallback((index: number) => {
    setFoods((prev) => prev.filter((_, i) => i !== index));
  }, []);

  const handleSave = () => {
    const trimmed = instruction.trim();
    if (!trimmed) {
      setFormErr('Write the instruction for this step.');
      return;
    }
    for (const f of foods) {
      if (!Number.isFinite(f.qty) || f.qty <= 0) {
        setFormErr(`Quantity for ${f.name} must be above zero.`);
        return;
      }
      if (!f.unit.trim()) {
        setFormErr(`Unit for ${f.name} is required.`);
        return;
      }
    }
    const timerSeconds = partsToSeconds(timerChoice !== 'none', minutes, seconds);
    if (timerChoice !== 'none' && (timerSeconds == null || timerSeconds <= 0)) {
      setFormErr('Enter a timer duration above zero seconds.');
      return;
    }
    const timerMode: TimerMode = timerChoice === 'repeat' ? 'repeat' : 'once';
    setFormErr(null);
    onSave({
      step_no: step.step_no,
      instruction: trimmed,
      timer_seconds: timerSeconds,
      timer_mode: timerMode,
      foods: foods.map((f) => ({ ...f, unit: f.unit.trim() })),
    });
  };

  return (
    <div className="space-y-4" data-testid="recipe-step-editor">
      <header className="flex items-center justify-between gap-2">
        <button type="button" onClick={onCancel}
          className="rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-3 py-2 min-h-[44px] text-sm font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
          ← Back
        </button>
        <h2 className="text-base font-semibold text-gray-900 dark:text-white">
          Step {step.step_no}
        </h2>
        {onDelete ? (
          <button type="button" onClick={onDelete}
            className="rounded-md border border-red-300 dark:border-red-700 px-3 py-2 min-h-[44px] text-sm font-medium text-red-700 dark:text-red-300 hover:bg-red-50 dark:hover:bg-red-900/20 focus:outline-none focus-visible:ring-2 focus-visible:ring-red-500">
            Delete
          </button>
        ) : (
          <span className="w-16" aria-hidden="true" />
        )}
      </header>

      <div className="space-y-4 rounded-xl border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4">
        <label className="block space-y-1">
          <span className="text-sm font-medium text-gray-700 dark:text-gray-200">Instruction</span>
          <textarea value={instruction} rows={3}
            onChange={(e) => setInstruction(e.target.value)}
            placeholder="e.g. Sear the steak on each side until browned."
            className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[88px] text-sm text-gray-900 dark:text-white focus:outline-none focus:ring-2 focus:ring-blue-500" />
        </label>

        {/* Step ingredients */}
        <div className="space-y-2">
          <div className="flex items-center justify-between gap-2">
            <span className="text-sm font-medium text-gray-700 dark:text-gray-200">
              Ingredients ({foods.length})
            </span>
          </div>

          {foods.length > 0 && (
            <ul className="space-y-2" aria-label="Step ingredients">
              {foods.map((food, idx) => (
                <li key={`${food.food_id}-${idx}`}
                  className="flex flex-wrap items-center gap-2 rounded-lg border border-gray-200 dark:border-gray-700 bg-gray-50 dark:bg-gray-900/50 p-2.5">
                  <span className="min-w-0 flex-1 truncate text-sm font-medium text-gray-900 dark:text-white">
                    {food.name}
                  </span>
                  <input type="number" step="any" min={0}
                    aria-label={`${food.name} quantity`}
                    value={Number.isFinite(food.qty) ? String(food.qty) : ''}
                    onChange={(e) => updateFoodQty(idx, e.target.value)}
                    className="w-20 rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-2 py-1.5 min-h-[44px] text-sm text-gray-900 dark:text-white tabular-nums" />
                  <input type="text"
                    aria-label={`${food.name} unit`}
                    value={food.unit}
                    onChange={(e) => updateFoodUnit(idx, e.target.value)}
                    className="w-20 rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-2 py-1.5 min-h-[44px] text-sm text-gray-900 dark:text-white" />
                  <button type="button" onClick={() => removeFood(idx)}
                    aria-label={`Remove ${food.name}`}
                    className="rounded-md border border-gray-300 dark:border-gray-600 px-2.5 py-1.5 min-h-[44px] text-xs font-medium text-gray-700 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700/50">
                    Remove
                  </button>
                </li>
              ))}
            </ul>
          )}

          <button type="button"
            onClick={() => {
              setConfirmPick(null);
              setPersistErr(null);
              setPickerOpen(true);
            }}
            className="w-full rounded-lg border border-dashed border-blue-400 dark:border-blue-600 bg-blue-50/50 dark:bg-blue-900/20 px-4 py-3 min-h-[48px] text-sm font-semibold text-blue-700 dark:text-blue-300 hover:bg-blue-50 dark:hover:bg-blue-900/30 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
            + Search or scan a food
          </button>
        </div>

        {/* Timer mode toggle */}
        <div className="space-y-2">
          <span className="block text-sm font-medium text-gray-700 dark:text-gray-200">Timer</span>
          <div className="grid grid-cols-3 gap-1.5" role="radiogroup" aria-label="Timer mode">
            {(['none', 'once', 'repeat'] as const).map((choice) => {
              const active = timerChoice === choice;
              const label = choice === 'none' ? 'None' : choice === 'once' ? 'Once' : 'Repeat';
              return (
                <button key={choice} type="button"
                  role="radio" aria-checked={active}
                  onClick={() => setTimerChoice(choice)}
                  className={`rounded-md border px-3 py-2 min-h-[44px] text-sm font-medium focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 ${
                    active
                      ? 'border-blue-600 bg-blue-600 text-white'
                      : 'border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50'
                  }`}>
                  {label}
                </button>
              );
            })}
          </div>
          {timerChoice !== 'none' && (
            <div className="grid grid-cols-2 gap-3 pt-1">
              <label className="block space-y-1">
                <span className="text-xs font-medium text-gray-600 dark:text-gray-300">Minutes</span>
                <input type="number" inputMode="numeric" min={0} step={1} value={minutes}
                  onChange={(e) => setMinutes(e.target.value)}
                  className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white" />
              </label>
              <label className="block space-y-1">
                <span className="text-xs font-medium text-gray-600 dark:text-gray-300">Seconds</span>
                <input type="number" inputMode="numeric" min={0} max={59} step={1} value={seconds}
                  onChange={(e) => setSeconds(e.target.value)}
                  className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white" />
              </label>
            </div>
          )}
        </div>

        {formErr != null && <ErrorBox label={`Step ${step.step_no}`} message={formErr} />}

        <div className="flex gap-2 pt-1">
          <button type="button" onClick={onCancel}
            className="flex-1 rounded-lg border border-gray-300 dark:border-gray-600 px-4 py-3 min-h-[48px] text-sm font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50">
            Cancel
          </button>
          <button type="button" onClick={handleSave}
            className="flex-1 rounded-lg bg-blue-600 hover:bg-blue-700 px-4 py-3 min-h-[48px] text-sm font-semibold text-white">
            Save step
          </button>
        </div>
      </div>

      {/* Food search / scan modal */}
      {pickerOpen && (
        <div className="fixed inset-0 z-50 flex items-end sm:items-center justify-center bg-black/50 p-0 sm:p-4"
          role="dialog" aria-modal="true" aria-label="Search or scan a food">
          <div className="max-h-[90dvh] w-full max-w-lg overflow-y-auto rounded-t-2xl sm:rounded-xl bg-white dark:bg-gray-800 p-4 shadow-xl space-y-4">
            <div className="flex items-center justify-between gap-2">
              <h3 className="text-base font-semibold text-gray-900 dark:text-white">
                {confirmPick ? 'Add ingredient' : 'Search or scan a food'}
              </h3>
              <button type="button"
                onClick={() => {
                  if (confirmPick) {
                    setConfirmPick(null);
                    setPersistErr(null);
                  } else {
                    setPickerOpen(false);
                  }
                }}
                className="rounded-md border border-gray-300 dark:border-gray-600 px-3 py-1.5 min-h-[44px] text-sm text-gray-700 dark:text-gray-200">
                {confirmPick ? 'Back' : 'Close'}
              </button>
            </div>

            {confirmPick ? (
              <div className="space-y-3">
                <label className="block space-y-1">
                  <span className="text-xs font-medium text-gray-600 dark:text-gray-300">Name</span>
                  <input type="text" value={confirmName}
                    onChange={(e) => setConfirmName(e.target.value)}
                    className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white" />
                </label>
                <div className="space-y-1">
                  <span className="block text-xs font-medium text-gray-600 dark:text-gray-300">Amount</span>
                  <AmountPicker
                    value={confirmAmount}
                    onChange={setConfirmAmount}
                    extraUnit={confirmPick.recipe_serving_unit ?? undefined}
                  />
                </div>
                {persistErr != null && <ErrorBox label="Ingredient" message={persistErr} />}
                <div className="flex gap-2 pt-1">
                  <button type="button" disabled={persisting}
                    onClick={() => { setConfirmPick(null); setPersistErr(null); }}
                    className="flex-1 rounded-md border border-gray-300 dark:border-gray-600 px-4 py-2 min-h-[44px] text-sm text-gray-700 dark:text-gray-200 disabled:opacity-50">
                    Cancel
                  </button>
                  <button type="button" disabled={persisting}
                    onClick={() => void addPickedFood()}
                    className="flex-1 rounded-md bg-blue-600 hover:bg-blue-700 px-4 py-2 min-h-[44px] text-sm font-semibold text-white disabled:opacity-50">
                    {persisting ? 'Saving…' : 'Add to step'}
                  </button>
                </div>
              </div>
            ) : (
              <FoodSearchPicker onPick={onPickFood} />
            )}
          </div>
        </div>
      )}
    </div>
  );
}

/** Compatibility default wrapper for existing callers until RecipeCreate migrates. */
export default function RecipeSteps({ steps, onChange }: {
  lines: SessionIngredient[];
  steps: RecipeStep[];
  onChange: (steps: RecipeStep[]) => void;
}) {
  const [active, setActive] = useState<EditableRecipeStep | null>(null);
  if (active) {
    return (
      <RecipeStepEditor
        step={active}
        onCancel={() => setActive(null)}
        onSave={(saved) => {
          const mapped: RecipeStep = {
            step_no: saved.step_no,
            instruction: saved.instruction,
            timer_seconds: saved.timer_seconds,
            timer_mode: saved.timer_mode,
            foods: saved.foods.map((f) => ({ food_id: f.food_id, qty: f.qty, unit: f.unit })),
          };
          const exists = steps.some((s) => s.step_no === saved.step_no);
          onChange(exists
            ? steps.map((s) => (s.step_no === saved.step_no ? mapped : s))
            : [...steps, mapped]);
          setActive(null);
        }}
      />
    );
  }
  return (
    <div className="space-y-2" data-testid="recipe-steps">
      <button type="button"
        onClick={() => setActive({
          step_no: steps.length + 1,
          instruction: '',
          timer_seconds: null,
          timer_mode: 'once',
          foods: [],
        })}
        className="w-full rounded-lg border border-dashed border-gray-300 dark:border-gray-600 px-4 py-3 min-h-[48px] text-sm font-medium text-gray-700 dark:text-gray-200">
        + Add step
      </button>
    </div>
  );
}
