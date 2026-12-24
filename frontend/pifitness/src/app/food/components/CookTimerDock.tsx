/**
 * CookTimerDock - compact bottom timer dock for RecipeCook.
 * Supports multiple independent timers (including multiple from the same step),
 * editable labels, repeatable +1 min, Dismiss/Done, one-tap Restart for repeat
 * timers, negative overtime countdowns, red expiry flash, deduped Web Audio
 * chime, and a "+ Timer" modal for named one-off timers.
 */
'use client';

import { useEffect, useRef, useState } from 'react';
import type { CookTimer } from '../../../lib/types/food-contract';

export type NormalizedCookTimer = Required<
  Pick<CookTimer, 'id' | 'label' | 'duration_seconds' | 'mode' | 'ends_at'>
> & { step_no: number | null };

/** Normalize legacy `{ step_no, ends_at }` or partial timers on load. */
export function normalizeCookTimer(
  raw: CookTimer,
  stepLabelByNo: Map<number, string>,
  index: number,
): NormalizedCookTimer {
  const stepNo = raw.step_no ?? null;
  const fallbackLabel = stepNo != null
    ? stepLabelByNo.get(stepNo) ?? `Step ${stepNo}`
    : 'Timer';
  const id = raw.id && raw.id.trim().length > 0
    ? raw.id
    : `legacy-${stepNo ?? 'custom'}-${index}-${raw.ends_at}`;
  const label = raw.label && raw.label.trim().length > 0 ? raw.label : fallbackLabel;
  const durationSeconds = typeof raw.duration_seconds === 'number' && Number.isFinite(raw.duration_seconds) && raw.duration_seconds > 0
    ? Math.round(raw.duration_seconds)
    : 60;
  const mode = raw.mode === 'repeat' ? 'repeat' : 'once';
  return {
    id,
    step_no: stepNo,
    label,
    duration_seconds: durationSeconds,
    mode,
    ends_at: raw.ends_at,
  };
}

/** Remaining whole seconds from an absolute deadline (negative when overdue). */
export function signedRemainingSeconds(endsAt: string, nowMs: number): number {
  const t = Date.parse(endsAt);
  if (!Number.isFinite(t)) return 0;
  return Math.ceil((t - nowMs) / 1000);
}

/** Format positive/zero as `m:ss` and negative overtime as `-m:ss`. */
export function formatCountdownSigned(totalSeconds: number): string {
  const rounded = Math.trunc(totalSeconds);
  const abs = Math.abs(rounded);
  const mm = Math.floor(abs / 60);
  const ss = String(abs % 60).padStart(2, '0');
  return rounded < 0 ? `-${mm}:${ss}` : `${mm}:${ss}`;
}

/** Best-effort short Web Audio chime with graceful fallback if blocked. */
function playExpiryChime(): void {
  try {
    if (typeof window === 'undefined') return;
    const AudioCtx = window.AudioContext
      ?? (window as unknown as { webkitAudioContext?: typeof AudioContext }).webkitAudioContext;
    if (!AudioCtx) return;
    const ctx = new AudioCtx();
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = 'sine';
    osc.frequency.setValueAtTime(880, ctx.currentTime);
    gain.gain.setValueAtTime(0.0001, ctx.currentTime);
    gain.gain.exponentialRampToValueAtTime(0.25, ctx.currentTime + 0.02);
    gain.gain.exponentialRampToValueAtTime(0.0001, ctx.currentTime + 0.45);
    osc.connect(gain);
    gain.connect(ctx.destination);
    osc.start();
    osc.stop(ctx.currentTime + 0.5);
    osc.onended = () => {
      ctx.close().catch(() => {});
    };
  } catch {
    // Autoplay blocked or Web Audio unavailable — visual alert still fires.
  }
}

export interface CookTimerDockProps {
  timers: CookTimer[];
  nowMs: number;
  stepLabelByNo: Map<number, string>;
  onAddOneMin: (id: string) => void;
  onRestart: (id: string) => void;
  onDismiss: (id: string) => void;
  onRename: (id: string, label: string) => void;
  onAddCustom: (label: string, seconds: number) => void;
}

export default function CookTimerDock({
  timers,
  nowMs,
  stepLabelByNo,
  onAddOneMin,
  onRestart,
  onDismiss,
  onRename,
  onAddCustom,
}: CookTimerDockProps) {
  const normalized = timers.map((t, i) => normalizeCookTimer(t, stepLabelByNo, i));
  const [modalOpen, setModalOpen] = useState(false);
  const [customLabel, setCustomLabel] = useState('');
  const [customMin, setCustomMin] = useState('5');
  const [customSec, setCustomSec] = useState('0');
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editingLabel, setEditingLabel] = useState('');

  // Dedupe expiry chimes per timer id (and ends_at so restarts chime again).
  const chimedRef = useRef<Set<string>>(new Set());

  useEffect(() => {
    const activeKeys = new Set<string>();
    let shouldChime = false;
    for (const timer of normalized) {
      const chimeKey = `${timer.id}|${timer.ends_at}`;
      activeKeys.add(chimeKey);
      const rem = signedRemainingSeconds(timer.ends_at, nowMs);
      if (rem <= 0 && !chimedRef.current.has(chimeKey)) {
        chimedRef.current.add(chimeKey);
        shouldChime = true;
      }
    }
    for (const key of Array.from(chimedRef.current)) {
      if (!activeKeys.has(key)) chimedRef.current.delete(key);
    }
    if (shouldChime) playExpiryChime();
  }, [normalized, nowMs]);

  const submitCustom = () => {
    const mins = Math.max(0, Number.parseInt(customMin || '0', 10) || 0);
    const secs = Math.max(0, Number.parseInt(customSec || '0', 10) || 0);
    const total = mins * 60 + secs;
    if (total <= 0) return;
    const label = customLabel.trim() || 'Timer';
    onAddCustom(label, total);
    setCustomLabel('');
    setCustomMin('5');
    setCustomSec('0');
    setModalOpen(false);
  };

  const commitRename = (id: string) => {
    const next = editingLabel.trim();
    if (next.length > 0) onRename(id, next);
    setEditingId(null);
    setEditingLabel('');
  };

  return (
    <div className="space-y-2" data-testid="cook-timer-dock">
      <div className="flex items-center justify-between gap-2">
        <span className="text-xs font-semibold uppercase tracking-wide text-gray-500 dark:text-gray-400">
          Timers {normalized.length > 0 ? `(${normalized.length})` : ''}
        </span>
        <button type="button" onClick={() => setModalOpen(true)}
          aria-label="Add custom timer"
          className="rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 px-3 py-1.5 min-h-[44px] text-xs font-semibold text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50 focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500">
          + Timer
        </button>
      </div>

      {normalized.length > 0 && (
        <ul aria-label="Active timers"
          className="max-h-40 space-y-2 overflow-y-auto pr-0.5">
          {normalized.map((timer) => {
            const rem = signedRemainingSeconds(timer.ends_at, nowMs);
            const isExpired = rem <= 0;
            const isEditing = editingId === timer.id;
            return (
              <li key={timer.id} data-testid={`cook-timer-${timer.id}`}
                className={`flex flex-wrap items-center justify-between gap-2 rounded-lg border px-2.5 py-2 ${
                  isExpired
                    ? 'border-red-600 bg-red-600 text-white animate-pulse'
                    : 'border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 text-gray-900 dark:text-white'
                }`}>
                <div className="flex min-w-0 flex-1 items-center gap-2">
                  <span aria-live="polite"
                    className={`flex-shrink-0 rounded px-2 py-0.5 text-sm font-bold tabular-nums ${
                      isExpired
                        ? 'bg-red-800 text-white'
                        : 'bg-gray-100 dark:bg-gray-700 text-gray-900 dark:text-white'
                    }`}>
                    {formatCountdownSigned(rem)}
                  </span>
                  {isEditing ? (
                    <input type="text" value={editingLabel}
                      autoFocus
                      aria-label="Timer label"
                      onChange={(e) => setEditingLabel(e.target.value)}
                      onBlur={() => commitRename(timer.id)}
                      onKeyDown={(e) => {
                        if (e.key === 'Enter') commitRename(timer.id);
                        if (e.key === 'Escape') {
                          setEditingId(null);
                          setEditingLabel('');
                        }
                      }}
                      className="min-w-0 flex-1 rounded border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-2 py-1 text-sm text-gray-900 dark:text-white focus:outline-none focus:ring-2 focus:ring-blue-500" />
                  ) : (
                    <button type="button"
                      onClick={() => {
                        setEditingId(timer.id);
                        setEditingLabel(timer.label);
                      }}
                      title="Tap to rename timer"
                      className={`min-w-0 flex-1 truncate text-left text-sm font-medium min-h-[44px] focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 rounded ${
                        isExpired ? 'text-white' : 'text-gray-800 dark:text-gray-100'
                      }`}>
                      {timer.label}
                    </button>
                  )}
                </div>

                <div className="flex flex-shrink-0 items-center gap-1.5">
                  <button type="button" onClick={() => onAddOneMin(timer.id)}
                    aria-label={`Add 1 minute to ${timer.label}`}
                    className={`rounded-md border px-2.5 py-1.5 min-h-[44px] text-xs font-semibold focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 ${
                      isExpired
                        ? 'border-white/60 bg-red-700 text-white hover:bg-red-800'
                        : 'border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700/50'
                    }`}>
                    +1
                  </button>
                  {timer.mode === 'repeat' && (
                    <button type="button" onClick={() => onRestart(timer.id)}
                      aria-label={`Restart ${timer.label}`}
                      className={`rounded-md border px-2.5 py-1.5 min-h-[44px] text-xs font-semibold focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 ${
                        isExpired
                          ? 'border-white/60 bg-red-700 text-white hover:bg-red-800'
                          : 'border-blue-300 dark:border-blue-700 bg-blue-50 dark:bg-blue-900/30 text-blue-700 dark:text-blue-200 hover:bg-blue-100 dark:hover:bg-blue-900/50'
                      }`}>
                      Restart
                    </button>
                  )}
                  <button type="button" onClick={() => onDismiss(timer.id)}
                    aria-label={`Done with ${timer.label}`}
                    className={`rounded-md px-2.5 py-1.5 min-h-[44px] text-xs font-semibold focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 ${
                      isExpired
                        ? 'bg-white text-red-700 hover:bg-gray-100'
                        : 'bg-gray-900 dark:bg-gray-100 text-white dark:text-gray-900 hover:opacity-90'
                    }`}>
                    Done
                  </button>
                </div>
              </li>
            );
          })}
        </ul>
      )}

      {modalOpen && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4"
          role="dialog" aria-modal="true" aria-label="New timer">
          <div className="w-full max-w-sm space-y-3 rounded-lg bg-white dark:bg-gray-800 p-4 shadow-xl">
            <h3 className="text-base font-semibold text-gray-900 dark:text-white">
              Add timer
            </h3>
            <label className="block space-y-1">
              <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Label</span>
              <input type="text" value={customLabel}
                placeholder="e.g. Rest meat"
                onChange={(e) => setCustomLabel(e.target.value)}
                className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white focus:outline-none focus:ring-2 focus:ring-blue-500" />
            </label>
            <div className="grid grid-cols-2 gap-2">
              <label className="block space-y-1">
                <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Minutes</span>
                <input type="number" inputMode="numeric" min={0} value={customMin}
                  onChange={(e) => setCustomMin(e.target.value)}
                  className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white focus:outline-none focus:ring-2 focus:ring-blue-500" />
              </label>
              <label className="block space-y-1">
                <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Seconds</span>
                <input type="number" inputMode="numeric" min={0} max={59} value={customSec}
                  onChange={(e) => setCustomSec(e.target.value)}
                  className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 min-h-[44px] text-sm text-gray-900 dark:text-white focus:outline-none focus:ring-2 focus:ring-blue-500" />
              </label>
            </div>
            <div className="flex gap-2 pt-1">
              <button type="button" onClick={() => setModalOpen(false)}
                className="flex-1 rounded-md border border-gray-300 dark:border-gray-600 px-4 py-2 min-h-[44px] text-sm text-gray-700 dark:text-gray-300">
                Cancel
              </button>
              <button type="button" onClick={submitCustom}
                className="flex-1 rounded-md bg-blue-600 hover:bg-blue-700 px-4 py-2 min-h-[44px] text-sm font-semibold text-white">
                Start timer
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
