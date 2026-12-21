'use client';

import React, { useEffect, useState } from 'react';
import { API } from '@/lib/api-client';
import { MISSING_VALUE, formatDurationMSS } from '@/lib/comparison-metrics';
import type { ActivitySearchMatch } from '@/lib/types/activity-report';

export interface FindMatchingModalProps {
  /** Whether the modal dialog is visible. */
  open: boolean;
  /** Default activity type chip selected when opening. */
  initialType: string | null;
  /** Reference distance in miles used to initialize the ±0.5 mi range. */
  initialDistanceMi: number | null;
  /** Called when the user closes the modal without selecting. */
  onClose: () => void;
  /** Called when the user selects a matching activity row. */
  onSelect: (activityId: number) => void;
}

const TYPE_OPTIONS: ReadonlyArray<{ value: string; label: string }> = [
  { value: 'Run', label: 'Running' },
  { value: 'Trail Run', label: 'Trail running' },
  { value: 'Hike', label: 'Hiking' },
  { value: 'Walk', label: 'Walking' },
  { value: 'Other', label: 'Other' },
];

function normalizeType(raw: string | null): string {
  if (!raw) return 'Run';
  const lower = raw.toLowerCase();
  if (lower.includes('trail')) return 'Trail Run';
  if (lower.includes('run')) return 'Run';
  if (lower.includes('hik')) return 'Hike';
  if (lower.includes('walk')) return 'Walk';
  return 'Other';
}

function formatMatchDate(isoUtc: string | null): string {
  if (!isoUtc) return MISSING_VALUE;
  const date = new Date(isoUtc);
  if (Number.isNaN(date.getTime())) return MISSING_VALUE;
  return date.toLocaleDateString(undefined, {
    day: 'numeric',
    month: 'short',
    year: 'numeric',
  });
}

function formatBoundInput(value: number | null): string {
  if (value == null || !Number.isFinite(value)) return '';
  return value.toFixed(1);
}

/**
 * Modal dialog for searching newest-first matching activities by type and
 * distance range (defaulting to ±0.5 mi around the current activity).
 */
export function FindMatchingModal({
  open,
  initialType,
  initialDistanceMi,
  onClose,
  onSelect,
}: FindMatchingModalProps): React.JSX.Element | null {
  const [activityType, setActivityType] = useState<string>(normalizeType(initialType));
  const [minDistanceText, setMinDistanceText] = useState<string>('');
  const [maxDistanceText, setMaxDistanceText] = useState<string>('');
  const [matches, setMatches] = useState<ActivitySearchMatch[]>([]);
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    setActivityType(normalizeType(initialType));
    if (initialDistanceMi != null && Number.isFinite(initialDistanceMi)) {
      setMinDistanceText(formatBoundInput(Math.max(0, initialDistanceMi - 0.5)));
      setMaxDistanceText(formatBoundInput(initialDistanceMi + 0.5));
    } else {
      setMinDistanceText('');
      setMaxDistanceText('');
    }
  }, [open, initialType, initialDistanceMi]);

  useEffect(() => {
    if (!open) return;
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [open, onClose]);

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    const timer = window.setTimeout(async () => {
      setLoading(true);
      setError(null);
      const minParsed = minDistanceText.trim() === '' ? null : Number(minDistanceText);
      const maxParsed = maxDistanceText.trim() === '' ? null : Number(maxDistanceText);
      try {
        const result = await API.activities.searchMatchingActivities({
          activity_type: activityType,
          min_distance_mi: minParsed != null && Number.isFinite(minParsed) ? minParsed : null,
          max_distance_mi: maxParsed != null && Number.isFinite(maxParsed) ? maxParsed : null,
          limit: 30,
        });
        if (!cancelled) {
          setMatches(result);
        }
      } catch (err) {
        if (!cancelled) {
          setMatches([]);
          setError(err instanceof Error ? err.message : 'Unable to load matching activities.');
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    }, 180);

    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [open, activityType, minDistanceText, maxDistanceText]);

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-end justify-center bg-black/70 p-0 sm:items-center sm:p-4"
      role="dialog"
      aria-modal="true"
      aria-labelledby="find-matching-title"
      onClick={(event) => {
        if (event.target === event.currentTarget) onClose();
      }}
    >
      <div className="flex max-h-[90vh] w-full max-w-md flex-col gap-4 overflow-hidden rounded-t-2xl border border-[#2c3a55] bg-[#0f1729] p-4 sm:rounded-2xl">
        <div className="flex items-center justify-between gap-2">
          <h2 id="find-matching-title" className="text-lg font-bold text-[#e8edf5]">
            Find matching activities
          </h2>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close modal"
            className="flex h-11 w-11 items-center justify-center rounded-xl border border-[#2c3a55] bg-[#1c2740] text-[#e8edf5] transition-colors hover:bg-[#26334f]"
          >
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <path d="M18 6 6 18" />
              <path d="m6 6 12 12" />
            </svg>
          </button>
        </div>

        <div className="flex flex-col gap-2">
          <span className="text-xs font-medium text-[#a9b8cf]">Type</span>
          <div className="flex flex-wrap gap-2" role="group" aria-label="Activity type">
            {TYPE_OPTIONS.map((opt) => {
              const selected = activityType === opt.value;
              return (
                <button
                  key={opt.value}
                  type="button"
                  onClick={() => setActivityType(opt.value)}
                  aria-pressed={selected}
                  className={
                    selected
                      ? 'min-h-[44px] rounded-xl bg-[#2f6df6] px-3.5 text-sm font-semibold text-white transition-colors'
                      : 'min-h-[44px] rounded-xl border border-[#2c3a55] bg-[#1c2740] px-3.5 text-sm font-semibold text-[#e8edf5] transition-colors hover:bg-[#26334f]'
                  }
                >
                  {opt.label}
                </button>
              );
            })}
          </div>
        </div>

        <div className="grid grid-cols-2 gap-3">
          <label className="flex flex-col gap-1.5 text-xs font-medium text-[#a9b8cf]">
            <span>Min distance, mi</span>
            <input
              type="number"
              inputMode="decimal"
              step="0.1"
              min="0"
              value={minDistanceText}
              onChange={(event) => setMinDistanceText(event.target.value)}
              placeholder="0.0"
              className="min-h-[44px] rounded-xl border border-[#2c3a55] bg-[#26334f] px-3 text-base font-medium text-[#e8edf5] tabular-nums placeholder:text-[#7f8fa8] focus:border-[#2f6df6] focus:outline-none"
            />
          </label>
          <label className="flex flex-col gap-1.5 text-xs font-medium text-[#a9b8cf]">
            <span>Max distance, mi</span>
            <input
              type="number"
              inputMode="decimal"
              step="0.1"
              min="0"
              value={maxDistanceText}
              onChange={(event) => setMaxDistanceText(event.target.value)}
              placeholder="10.0"
              className="min-h-[44px] rounded-xl border border-[#2c3a55] bg-[#26334f] px-3 text-base font-medium text-[#e8edf5] tabular-nums placeholder:text-[#7f8fa8] focus:border-[#2f6df6] focus:outline-none"
            />
          </label>
        </div>

        <div className="flex min-h-0 flex-1 flex-col gap-2">
          <span className="text-xs font-medium text-[#a9b8cf]">Matches, newest first</span>

          <div className="flex max-h-[46vh] flex-col gap-2 overflow-y-auto pr-0.5">
            {loading ? (
              <div className="rounded-xl border border-[#2c3a55] bg-[#1c2740] p-4 text-sm text-[#a9b8cf]">
                Searching activities…
              </div>
            ) : error ? (
              <div className="rounded-xl border border-[#2c3a55] bg-[#1c2740] p-4 text-sm text-[#ff9f5a]">
                {error}
              </div>
            ) : matches.length === 0 ? (
              <div className="rounded-xl border border-[#2c3a55] bg-[#1c2740] p-4 text-sm text-[#a9b8cf]">
                No matching activities found.
              </div>
            ) : (
              matches.map((match) => {
                const title = match.course_name || match.activity_name || 'Activity';
                const distanceText =
                  match.distance_mi != null && Number.isFinite(match.distance_mi)
                    ? `${match.distance_mi.toFixed(1)} mi`
                    : `${MISSING_VALUE} mi`;
                return (
                  <button
                    key={match.activity_id}
                    type="button"
                    onClick={() => onSelect(match.activity_id)}
                    className="flex min-h-[56px] w-full items-center justify-between gap-3 rounded-xl border border-[#2c3a55] bg-[#26334f] px-3.5 py-2.5 text-left transition-colors hover:bg-[#2d3d5e]"
                  >
                    <div className="min-w-0 flex-1">
                      <div className="truncate text-sm font-semibold text-[#e8edf5]">
                        {title}
                      </div>
                      <div className="mt-0.5 text-xs text-[#a9b8cf] tabular-nums">
                        {formatMatchDate(match.start_time_utc)} · {distanceText}
                      </div>
                    </div>
                    <div className="shrink-0 text-sm font-semibold text-[#e8edf5] tabular-nums">
                      {formatDurationMSS(match.elapsed_duration_s)}
                    </div>
                  </button>
                );
              })
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
