/**
 * RecipeCook - focused step-by-step cook mode.
 * One step at a time with large instruction text, tappable ingredient rows
 * (name + qty/unit only), segmented progress bar, next-step preview, Back /
 * Done-next-step / Finish-recipe navigation, wake-lock, and debounced
 * full-replace cook-state persistence.
 */
'use client';

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { API } from '../../../lib/api-client';
import type {
  CookFoodCheck,
  CookState,
  CookTimer,
  RecipeDetail,
  RecipeIngredient,
  RecipeStepDetail,
  TimerMode,
} from '../../../lib/types/food-contract';
import { useUIStore } from '../../../stores/uiStore';
import CookTimerDock, {
  normalizeCookTimer,
  signedRemainingSeconds,
} from './CookTimerDock';
import { ErrorBox, LoadingSkeleton } from './food-ui';

/** Identity of one step-ingredient checkbox — must invert CookFoodCheck exactly. */
export function foodCheckKey(check: Pick<CookFoodCheck, 'step_no' | 'food_id' | 'unit'>): string {
  return `${check.step_no}|${check.food_id}|${check.unit}`;
}

/** Remaining whole seconds from an absolute deadline (clamped at 0). */
export function remainingSeconds(endsAt: string, nowMs: number): number {
  const t = Date.parse(endsAt);
  if (!Number.isFinite(t)) return 0;
  return Math.max(0, Math.ceil((t - nowMs) / 1000));
}

/** Human countdown label: whole minutes + seconds (never negative). */
export function formatCountdown(totalSeconds: number): string {
  const t = Math.max(0, Math.floor(totalSeconds));
  return `${Math.floor(t / 60)}:${String(t % 60).padStart(2, '0')}`;
}

function errMsg(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function ingredientKey(item: Pick<RecipeIngredient, 'food_id' | 'unit'>): string {
  return `${item.food_id ?? 'null'}|${item.unit}`;
}

function stepShortLabel(stepNo: number, instruction: string): string {
  const trimmed = instruction.trim();
  if (!trimmed) return `Step ${stepNo}`;
  return trimmed.length > 28 ? `${trimmed.slice(0, 27)}…` : trimmed;
}

function makeTimerId(prefix: string): string {
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
}

export interface RecipeCookProps {
  recipeId: number;
  onBack: () => void;
  onCompleted: () => void;
  onEdit: () => void;
}

export default function RecipeCook({ recipeId, onBack, onCompleted, onEdit }: RecipeCookProps) {
  const setHideBottomNav = useUIStore((s) => s.setHideBottomNav);

  const [detail, setDetail] = useState<RecipeDetail | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const [currentIndex, setCurrentIndex] = useState(0);
  const [checkedSteps, setCheckedSteps] = useState<number[]>([]);
  const [checkedFoods, setCheckedFoods] = useState<CookFoodCheck[]>([]);
  const [timers, setTimers] = useState<CookTimer[]>([]);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [completing, setCompleting] = useState(false);
  const [confirmComplete, setConfirmComplete] = useState(false);
  const [nowMs, setNowMs] = useState(() => Date.now());

  const stateRef = useRef({ checkedSteps, checkedFoods, timers });
  stateRef.current = { checkedSteps, checkedFoods, timers };
  const persistTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Hide portrait bottom nav while actively cooking; restore on unmount.
  useEffect(() => {
    setHideBottomNav(true);
    return () => {
      setHideBottomNav(false);
    };
  }, [setHideBottomNav]);

  // Hydrate: recipe detail + persisted session (empty lists = no session).
  useEffect(() => {
    let live = true;
    setLoading(true);
    setLoadError(null);
    (async () => {
      try {
        const [d, s]: [RecipeDetail, CookState] = await Promise.all([
          API.food.recipeDetail(recipeId),
          API.food.getCookState(recipeId),
        ]);
        if (!live) return;
        setDetail(d);
        setCheckedSteps([...s.checked_steps]);
        setCheckedFoods([...s.checked_foods]);
        const labelMap = new Map<number, string>();
        for (const st of d.steps) {
          labelMap.set(st.step_no, stepShortLabel(st.step_no, st.instruction));
        }
        setTimers(s.timers.map((t, i) => normalizeCookTimer(t, labelMap, i)));
        if (d.steps.length > 0) {
          const done = new Set(s.checked_steps);
          const firstUnchecked = d.steps.findIndex((st) => !done.has(st.step_no));
          setCurrentIndex(firstUnchecked >= 0 ? firstUnchecked : d.steps.length - 1);
        } else {
          setCurrentIndex(0);
        }
      } catch (error) {
        if (!live) return;
        setLoadError(errMsg(error));
      } finally {
        if (live) setLoading(false);
      }
    })();
    return () => { live = false; };
  }, [recipeId]);

  // Debounced persist of the full session (server is full-replace).
  const persist = useCallback((next: {
    checkedSteps: number[]; checkedFoods: CookFoodCheck[]; timers: CookTimer[];
  }) => {
    if (persistTimer.current) clearTimeout(persistTimer.current);
    persistTimer.current = setTimeout(() => {
      API.food.saveCookState(recipeId, {
        checked_steps: next.checkedSteps,
        checked_foods: next.checkedFoods,
        timers: next.timers,
      }).catch((error: unknown) => setSaveError(errMsg(error)));
    }, 300);
  }, [recipeId]);

  useEffect(() => () => {
    if (persistTimer.current) clearTimeout(persistTimer.current);
  }, []);

  const update = useCallback((next: {
    checkedSteps: number[]; checkedFoods: CookFoodCheck[]; timers: CookTimer[];
  }) => {
    setCheckedSteps(next.checkedSteps);
    setCheckedFoods(next.checkedFoods);
    setTimers(next.timers);
    persist(next);
  }, [persist]);

  // 1s tick — countdowns derive from absolute deadlines, never a local tick.
  useEffect(() => {
    const id = setInterval(() => setNowMs(Date.now()), 1000);
    return () => clearInterval(id);
  }, []);

  // Wake lock while cooking (graceful fallback where unsupported/denied).
  useEffect(() => {
    let lock: { release?: () => Promise<void> } | null = null;
    let cancelled = false;
    (async () => {
      try {
        const nav = navigator as Navigator & {
          wakeLock?: { request: (kind: string) => Promise<{ release?: () => Promise<void> }> };
        };
        if (typeof navigator === 'undefined' || nav.wakeLock == null) return;
        const got = await nav.wakeLock.request('screen');
        if (!cancelled) lock = got;
        else await got.release?.();
      } catch {
        // Unsupported or denied — cooking continues without the lock.
      }
    })();
    return () => {
      cancelled = true;
      lock?.release?.().catch(() => {});
    };
  }, []);

  const toggleFood = useCallback((check: CookFoodCheck) => {
    const cur = stateRef.current;
    const key = foodCheckKey(check);
    const on = cur.checkedFoods.some((c) => foodCheckKey(c) === key);
    update({
      ...cur,
      checkedFoods: on
        ? cur.checkedFoods.filter((c) => foodCheckKey(c) !== key)
        : [...cur.checkedFoods, check],
    });
  }, [update]);

  const startTimer = useCallback((stepNo: number, seconds: number, label: string, mode: TimerMode) => {
    const cur = stateRef.current;
    const durationSeconds = Math.max(1, Math.round(seconds));
    const endsAt = new Date(Date.now() + durationSeconds * 1000).toISOString();
    const nextTimer: CookTimer = {
      id: makeTimerId(`s${stepNo}`),
      step_no: stepNo,
      label,
      duration_seconds: durationSeconds,
      mode,
      ends_at: endsAt,
    };
    update({ ...cur, timers: [...cur.timers, nextTimer] });
  }, [update]);

  const addOneMin = useCallback((id: string) => {
    const cur = stateRef.current;
    const now = Date.now();
    update({
      ...cur,
      timers: cur.timers.map((t) => {
        if (t.id !== id) return t;
        const parsed = Date.parse(t.ends_at);
        const base = Number.isFinite(parsed) && parsed > now ? parsed : now;
        return { ...t, ends_at: new Date(base + 60_000).toISOString() };
      }),
    });
  }, [update]);

  const restartTimer = useCallback((id: string) => {
    const cur = stateRef.current;
    const now = Date.now();
    update({
      ...cur,
      timers: cur.timers.map((t) => {
        if (t.id !== id) return t;
        const dur = Math.max(1, t.duration_seconds ?? 60);
        return { ...t, ends_at: new Date(now + dur * 1000).toISOString() };
      }),
    });
  }, [update]);

  const dismissTimer = useCallback((id: string) => {
    const cur = stateRef.current;
    update({ ...cur, timers: cur.timers.filter((t) => t.id !== id) });
  }, [update]);

  const renameTimer = useCallback((id: string, label: string) => {
    const cur = stateRef.current;
    update({
      ...cur,
      timers: cur.timers.map((t) => (t.id === id ? { ...t, label } : t)),
    });
  }, [update]);

  const addCustomTimer = useCallback((label: string, seconds: number) => {
    const cur = stateRef.current;
    const durationSeconds = Math.max(1, Math.round(seconds));
    const nextTimer: CookTimer = {
      id: makeTimerId('c'),
      step_no: null,
      label,
      duration_seconds: durationSeconds,
      mode: 'once',
      ends_at: new Date(Date.now() + durationSeconds * 1000).toISOString(),
    };
    update({ ...cur, timers: [...cur.timers, nextTimer] });
  }, [update]);

  const effectiveSteps: RecipeStepDetail[] = useMemo(() => {
    if (!detail) return [];
    if (detail.steps.length > 0) return detail.steps;
    return [
      {
        step_no: 1,
        instruction: 'Combine',
        timer_seconds: null,
        timer_mode: 'once',
        foods: detail.ingredients,
      },
    ];
  }, [detail]);

  const otherIngredients: RecipeIngredient[] = useMemo(() => {
    if (!detail || detail.steps.length === 0) return [];
    const assigned = new Set<string>();
    for (const step of detail.steps) {
      for (const food of step.foods) {
        assigned.add(ingredientKey(food));
      }
    }
    return detail.ingredients.filter((ing) => !assigned.has(ingredientKey(ing)));
  }, [detail]);

  const stepLabelByNo = useMemo(() => {
    const map = new Map<number, string>();
    for (const step of effectiveSteps) {
      map.set(step.step_no, stepShortLabel(step.step_no, step.instruction));
    }
    return map;
  }, [effectiveSteps]);

  const expired = useMemo(
    () => timers.filter((t) => signedRemainingSeconds(t.ends_at, nowMs) <= 0),
    [timers, nowMs],
  );

  const onComplete = useCallback(async () => {
    setCompleting(true);
    setSaveError(null);
    try {
      await API.food.completeRecipe(recipeId);
      onCompleted();
    } catch (error) {
      setSaveError(errMsg(error));
    } finally {
      setCompleting(false);
      setConfirmComplete(false);
    }
  }, [recipeId, onCompleted]);

  const safeIndex = Math.min(Math.max(0, currentIndex), Math.max(0, effectiveSteps.length - 1));
  const activeStep = effectiveSteps[safeIndex] ?? null;
  const nextStep = effectiveSteps[safeIndex + 1] ?? null;
  const isFirst = safeIndex === 0;
  const isLast = safeIndex >= effectiveSteps.length - 1;

  const handleNext = useCallback(() => {
    if (!activeStep) return;
    const cur = stateRef.current;
    const nextChecked = cur.checkedSteps.includes(activeStep.step_no)
      ? cur.checkedSteps
      : [...cur.checkedSteps, activeStep.step_no];
    update({ ...cur, checkedSteps: nextChecked });
    if (safeIndex < effectiveSteps.length - 1) {
      setCurrentIndex(safeIndex + 1);
    }
  }, [activeStep, effectiveSteps.length, safeIndex, update]);

  const handleBack = useCallback(() => {
    if (safeIndex > 0) {
      setCurrentIndex(safeIndex - 1);
    } else {
      onBack();
    }
  }, [safeIndex, onBack]);

  if (loading) return <LoadingSkeleton rows={5} testId="recipe-cook" />;
  if (loadError != null || detail == null || activeStep == null) {
    return (
      <div className="space-y-4" data-testid="recipe-cook">
        <button type="button" onClick={onBack}
          className="rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-4 py-2 min-h-[44px] text-sm text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
          ← Back to recipes
        </button>
        <ErrorBox label="Recipe" message={loadError ?? 'Recipe not found.'} />
      </div>
    );
  }

  const doneSet = new Set(checkedSteps);
  const expiredFlash = expired.length > 0;

  return (
    <div className="flex min-h-[calc(100dvh-1rem)] flex-col justify-between gap-4 pb-[env(safe-area-inset-bottom)]"
      data-testid="recipe-cook">
      <div className="space-y-4">
        {/* Top bar */}
        <header className="flex items-center justify-between gap-2">
          <button type="button" onClick={onBack}
            aria-label="Exit cook mode"
            className="rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-3 py-2 min-h-[44px] text-sm font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
            ← Recipes
          </button>
          <div className="min-w-0 flex-1 text-center">
            <h2 className="truncate text-sm font-semibold text-gray-900 dark:text-white">
              {detail.title}
            </h2>
            <p className="text-xs text-gray-500 dark:text-gray-400">
              Step {safeIndex + 1} of {effectiveSteps.length}
            </p>
          </div>
          <button type="button" onClick={onEdit}
            className="rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-3 py-2 min-h-[44px] text-sm font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
            Edit
          </button>
        </header>

        {/* Segmented progress bar */}
        <div role="progressbar"
          aria-label="Recipe progress"
          aria-valuenow={safeIndex + 1}
          aria-valuemin={1}
          aria-valuemax={effectiveSteps.length}
          className="flex gap-1">
          {effectiveSteps.map((step, idx) => {
            const isActive = idx === safeIndex;
            const isDone = doneSet.has(step.step_no);
            const segColor = isActive
              ? 'bg-blue-600'
              : isDone
                ? 'bg-emerald-500 dark:bg-emerald-400'
                : 'bg-gray-200 dark:bg-gray-700';
            return (
              <button key={step.step_no} type="button"
                onClick={() => setCurrentIndex(idx)}
                aria-label={`Go to step ${idx + 1}`}
                className="flex flex-1 items-center py-2 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 rounded-sm">
                <span className={`block h-2 w-full rounded-full transition-colors ${segColor}`} />
              </button>
            );
          })}
        </div>

        {expiredFlash && (
          <div role="alert" data-testid="cook-timer-expired"
            className="rounded-lg border border-red-600 bg-red-600 p-3 text-sm font-semibold text-white">
            {expired.length === 1
              ? `${expired[0].label ?? (expired[0].step_no != null ? `Step ${expired[0].step_no}` : 'Timer')} is done.`
              : `${expired.length} timers are done.`}{' '}
            Clear each with its Done button.
          </div>
        )}

        {saveError != null && <ErrorBox label="Cook state" message={saveError} />}

        {/* Active step card */}
        <section data-testid={`cook-step-${activeStep.step_no}`}
          aria-label={`Step ${safeIndex + 1}`}
          className="space-y-4 rounded-xl border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4 shadow-sm">
          <div className="space-y-2">
            <span className="inline-block rounded-full bg-blue-50 dark:bg-blue-900/30 px-2.5 py-0.5 text-xs font-semibold text-blue-700 dark:text-blue-300">
              {isLast && effectiveSteps.length === 1
                ? 'Step 1'
                : `Step ${safeIndex + 1} of ${effectiveSteps.length}`}
            </span>
            <p className="text-xl font-medium leading-snug text-gray-900 dark:text-white break-words">
              {activeStep.instruction}
            </p>
          </div>

          <StepIngredients
            stepNo={activeStep.step_no}
            foods={activeStep.foods}
            checkedFoods={checkedFoods}
            onToggle={toggleFood}
          />

          {activeStep.timer_seconds != null && (
            <div className="pt-1">
              <button type="button"
                onClick={() => startTimer(
                  activeStep.step_no,
                  activeStep.timer_seconds as number,
                  stepLabelByNo.get(activeStep.step_no) ?? `Step ${activeStep.step_no}`,
                  activeStep.timer_mode === 'repeat' ? 'repeat' : 'once',
                )}
                aria-label={`Start step ${activeStep.step_no} timer`}
                className="rounded-lg bg-blue-600 hover:bg-blue-700 px-4 py-2 min-h-[44px] text-sm font-medium text-white focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
                Start {formatCountdown(activeStep.timer_seconds)} timer
                {activeStep.timer_mode === 'repeat' ? ' (repeat)' : ''}
              </button>
            </div>
          )}
        </section>

        {/* Unassigned ingredients from legacy recipes */}
        {otherIngredients.length > 0 && (
          <section aria-label="Other ingredients"
            className="rounded-xl border border-amber-200 dark:border-amber-800 bg-amber-50/60 dark:bg-amber-900/20 p-3">
            <h3 className="text-xs font-semibold uppercase tracking-wide text-amber-800 dark:text-amber-300">
              Other ingredients
            </h3>
            <StepIngredients
              stepNo={0}
              foods={otherIngredients}
              checkedFoods={checkedFoods}
              onToggle={toggleFood}
            />
          </section>
        )}

        {/* Next-step preview or Last step indicator */}
        <div className="rounded-lg border border-dashed border-gray-300 dark:border-gray-600 px-3 py-2 text-sm text-gray-600 dark:text-gray-300">
          {nextStep ? (
            <p className="truncate">
              <span className="font-semibold text-gray-700 dark:text-gray-200">Next:</span>{' '}
              {nextStep.instruction}
            </p>
          ) : (
            <p className="font-semibold text-gray-700 dark:text-gray-200">Last step</p>
          )}
        </div>
      </div>

      {/* Bottom timer dock + navigation controls */}
      <footer className="sticky bottom-0 z-10 -mx-1 space-y-3 border-t border-gray-200 dark:border-gray-700 bg-gray-50/95 dark:bg-gray-900/95 px-1 pt-2.5 pb-2 backdrop-blur">
        <CookTimerDock
          timers={timers}
          nowMs={nowMs}
          stepLabelByNo={stepLabelByNo}
          onAddOneMin={addOneMin}
          onRestart={restartTimer}
          onDismiss={dismissTimer}
          onRename={renameTimer}
          onAddCustom={addCustomTimer}
        />
        <div className="flex gap-2">
          <button type="button" onClick={handleBack}
            className="rounded-lg border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-4 py-3 min-h-[48px] text-sm font-medium text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 active:scale-[0.99] focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
            {isFirst ? 'Exit' : '← Back'}
          </button>
          {isLast ? (
            <button type="button" onClick={() => setConfirmComplete(true)} disabled={completing}
              className="flex-1 rounded-lg bg-blue-600 hover:bg-blue-700 disabled:opacity-50 px-4 py-3 min-h-[48px] text-sm font-semibold text-white active:scale-[0.99] focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
              {completing ? 'Finishing…' : 'Finish recipe'}
            </button>
          ) : (
            <button type="button" onClick={handleNext}
              className="flex-1 rounded-lg bg-blue-600 hover:bg-blue-700 px-4 py-3 min-h-[48px] text-sm font-semibold text-white active:scale-[0.99] focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
              Done, next step
            </button>
          )}
        </div>
      </footer>

      {confirmComplete && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4"
          role="dialog" aria-modal="true" aria-label="Finish recipe">
          <div className="w-full max-w-md space-y-3 rounded-lg bg-white dark:bg-gray-800 p-4 shadow-xl">
            <h3 className="text-base font-semibold text-gray-900 dark:text-white">
              Mark {detail.title} complete?
            </h3>
            <p className="text-sm text-gray-700 dark:text-gray-200">
              This counts one more preparation and clears the cook state. There is no undo.
            </p>
            <div className="flex gap-2">
              <button type="button" disabled={completing}
                onClick={() => setConfirmComplete(false)}
                className="flex-1 rounded-md border border-gray-300 dark:border-gray-600 px-4 py-2 min-h-[44px] text-sm text-gray-700 dark:text-gray-300 disabled:opacity-50">
                Cancel
              </button>
              <button type="button" disabled={completing} onClick={() => void onComplete()}
                className="flex-1 rounded-md bg-blue-600 hover:bg-blue-700 px-4 py-2 min-h-[44px] text-sm font-medium text-white disabled:opacity-50">
                {completing ? 'Completing…' : 'Yes, complete'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

function StepIngredients({ stepNo, foods, checkedFoods, onToggle }: {
  stepNo: number;
  foods: RecipeIngredient[];
  checkedFoods: CookFoodCheck[];
  onToggle: (check: CookFoodCheck) => void;
}) {
  if (foods.length === 0) return null;
  return (
    <ul aria-label={stepNo === 0 ? 'Other ingredients' : `Step ${stepNo} ingredients`}
      className="divide-y divide-gray-100 dark:divide-gray-700">
      {foods.map((f, i) => {
        const key = foodCheckKey({ step_no: stepNo, food_id: f.food_id, unit: f.unit });
        const foodOn = checkedFoods.some((c) => foodCheckKey(c) === key);
        const label = f.name ?? `Food #${f.food_id}`;
        return (
          <li key={`${f.food_id}-${f.unit}-${i}`}>
            <button type="button"
              onClick={() => onToggle({ step_no: stepNo, food_id: f.food_id, unit: f.unit })}
              aria-pressed={foodOn}
              aria-label={`${label} ${f.qty} ${f.unit}`}
              className="flex w-full items-center justify-between gap-3 py-2.5 min-h-[48px] text-left active:bg-gray-50 dark:active:bg-gray-700/40 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 rounded-md">
              <span className="flex min-w-0 items-center gap-3">
                <span aria-hidden="true"
                  className={`flex h-6 w-6 flex-shrink-0 items-center justify-center rounded-md border text-xs font-bold ${
                    foodOn
                      ? 'border-blue-600 bg-blue-600 text-white'
                      : 'border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800'
                  }`}>
                  {foodOn ? '✓' : ''}
                </span>
                <span className={`truncate text-base ${
                  foodOn
                    ? 'italic text-gray-500 dark:text-gray-400 line-through'
                    : 'text-gray-900 dark:text-white'
                }`}>
                  {label}
                </span>
              </span>
              <span className={`flex-shrink-0 text-sm font-medium tabular-nums ${
                foodOn
                  ? 'text-gray-400 dark:text-gray-500 line-through'
                  : 'text-gray-600 dark:text-gray-300'
              }`}>
                {f.qty} {f.unit}
              </span>
            </button>
          </li>
        );
      })}
    </ul>
  );
}
