'use client';

import React from 'react';
import {
  DIRECTION_COLORS,
  MISSING_VALUE,
  formatDeltaWithDirection,
  getMetricDefinition,
} from '@/lib/comparison-metrics';
import { BASELINE_LABELS, type ActivityReport } from '@/lib/types/activity-report';
import { RankMedal } from './RankMedal';

export interface ActivityHeaderProps {
  /** Loaded activity report, or null while loading / unavailable. */
  report: ActivityReport | null;
  /** True while fetching report data. */
  loading: boolean;
  /** True while running post-processing refresh for the current activity. */
  postprocessing: boolean;
  /** Navigate to the prior (older) qualifying activity. */
  onPrev: () => void;
  /** Navigate to the next (newer) qualifying activity. */
  onNext: () => void;
  /** Trigger post-processing / report refresh. */
  onRefresh: () => void;
  /** Open the Find Matching Activities modal. */
  onOpenSearch: () => void;
  /** Attempt to find and confirm a closest course match for an unmatched activity. */
  onMatchCourse?: () => void;
}

function formatActivityDateTime(isoUtc: string): string {
  const date = new Date(isoUtc);
  if (Number.isNaN(date.getTime())) return MISSING_VALUE;
  const datePart = date.toLocaleDateString(undefined, {
    day: 'numeric',
    month: 'short',
    year: 'numeric',
  });
  const timePart = date.toLocaleTimeString(undefined, {
    hour: 'numeric',
    minute: '2-digit',
  });
  return `${datePart} · ${timePart}`;
}

function formatActivityTypeFallback(typeName: string): string {
  const cleaned = typeName.replace(/_/g, ' ').trim();
  if (!cleaned) return 'Activity';
  return cleaned.charAt(0).toUpperCase() + cleaned.slice(1);
}

interface VerdictPillProps {
  label: string;
  deltaS: number | null;
  currentS: number | null;
  baselineS: number | null;
}

function VerdictPill({ label, deltaS, currentS, baselineS }: VerdictPillProps) {
  const timeDef = getMetricDefinition('elapsed_duration_s')!;
  const formatted =
    currentS != null && baselineS != null
      ? formatDeltaWithDirection(timeDef, currentS, baselineS)
      : deltaS != null
        ? formatDeltaWithDirection(timeDef, deltaS, 0)
        : {
            delta: null,
            text: MISSING_VALUE,
            direction: 'neutral' as const,
            color: DIRECTION_COLORS.noData,
          };

  const bgColor =
    formatted.direction === 'better'
      ? 'rgba(108, 178, 255, 0.14)'
      : formatted.direction === 'worse'
        ? 'rgba(255, 159, 90, 0.14)'
        : '#26334f';

  const borderColor =
    formatted.direction === 'better'
      ? 'rgba(108, 178, 255, 0.35)'
      : formatted.direction === 'worse'
        ? 'rgba(255, 159, 90, 0.35)'
        : '#2c3a55';

  return (
    <span
      className="inline-flex shrink-0 items-center whitespace-nowrap rounded-full border px-2.5 py-1 text-xs font-semibold tabular-nums"
      style={{
        backgroundColor: bgColor,
        borderColor,
        color: formatted.color,
      }}
    >
      <span>
        {formatted.text} vs {label}
      </span>
    </span>
  );
}

/**
 * Top header for the unified Recent Activity comparison screen.
 * Shows title, local date/time, ≥44px search/prev/next/refresh buttons,
 * and verdict pills (or "First attempt" when no baseline exists).
 */
export function ActivityHeader({
  report,
  loading,
  postprocessing,
  onPrev,
  onNext,
  onRefresh,
  onOpenSearch,
  onMatchCourse,
}: ActivityHeaderProps): React.JSX.Element {
  const title =
    report?.course?.name ||
    report?.header.activity_name ||
    (report ? formatActivityTypeFallback(report.header.activity_type_name) : 'Recent Activity');

  const subtitle = report ? formatActivityDateTime(report.header.start_utc) : '';
  const isFirstAttempt = Boolean(report?.is_first_attempt);
  const currentTimeS =
    report?.metrics?.elapsed_duration_s ?? report?.header.total_time_s ?? null;
  const priorTimeS = report?.baselines?.prior?.metrics.elapsed_duration_s ?? null;
  const allTimeS = report?.baselines?.all_time?.metrics.elapsed_duration_s ?? null;
  const priorDeltaS = report?.course?.prior_delta_s ?? null;
  const allTimeDeltaS = report?.course?.best_delta_s ?? null;

  const canPrev = Boolean(report?.nav.prev_activity_id) && !loading;
  const canNext = Boolean(report?.nav.next_activity_id) && !loading;

  return (
    <header className="flex flex-col gap-3">
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0 flex-1">
          <h1 className="truncate text-xl font-bold tracking-tight text-[#e8edf5]">
            {title}
          </h1>
          <p className="mt-0.5 text-sm text-[#a9b8cf] tabular-nums">
            {loading && !report ? 'Loading activity…' : subtitle}
          </p>
        </div>

        <div className="flex shrink-0 items-center gap-1.5">
          <button
            type="button"
            onClick={onOpenSearch}
            aria-label="Find matching activities"
            className="flex h-11 w-11 items-center justify-center rounded-xl border border-[#2c3a55] bg-[#1c2740] text-[#e8edf5] transition-colors hover:bg-[#26334f]"
          >
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <circle cx="11" cy="11" r="7" />
              <path d="m20 20-3.5-3.5" />
            </svg>
          </button>

          <button
            type="button"
            onClick={onPrev}
            disabled={!canPrev}
            aria-label="Previous activity"
            className="flex h-11 w-11 items-center justify-center rounded-xl border border-[#2c3a55] bg-[#1c2740] text-[#e8edf5] transition-colors hover:bg-[#26334f] disabled:cursor-not-allowed disabled:opacity-40"
          >
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <path d="m15 18-6-6 6-6" />
            </svg>
          </button>

          <button
            type="button"
            onClick={onNext}
            disabled={!canNext}
            aria-label="Next activity"
            className="flex h-11 w-11 items-center justify-center rounded-xl border border-[#2c3a55] bg-[#1c2740] text-[#e8edf5] transition-colors hover:bg-[#26334f] disabled:cursor-not-allowed disabled:opacity-40"
          >
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <path d="m9 18 6-6-6-6" />
            </svg>
          </button>

          <button
            type="button"
            onClick={onRefresh}
            disabled={loading || postprocessing || !report}
            aria-label="Refresh activity report"
            className="flex h-11 w-11 items-center justify-center rounded-xl border border-[#2c3a55] bg-[#1c2740] text-[#e8edf5] transition-colors hover:bg-[#26334f] disabled:cursor-not-allowed disabled:opacity-40"
          >
            <svg
              width="18"
              height="18"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              strokeWidth="2"
              strokeLinecap="round"
              strokeLinejoin="round"
              aria-hidden="true"
              className={postprocessing ? 'animate-spin' : ''}
            >
              <path d="M21 12a9 9 0 1 1-2.64-6.36" />
              <path d="M21 3v6h-6" />
            </svg>
          </button>
        </div>
      </div>

      {report ? (
        <div
          className="flex flex-nowrap items-center gap-1.5 overflow-x-hidden"
          aria-label="Activity summary verdicts"
        >
          {report.course && report.course.all_time_rank != null ? (
            <RankMedal
              rank={report.course.all_time_rank}
              total={report.course.total_attempts}
              variant="pill"
            />
          ) : null}

          {isFirstAttempt ? (
            onMatchCourse ? (
              <button
                type="button"
                onClick={onMatchCourse}
                className="inline-flex shrink-0 items-center whitespace-nowrap rounded-full border border-[#6cb2ff]/40 bg-[#26334f] px-3 py-1 text-xs font-semibold text-[#6cb2ff] underline-offset-2 transition-colors hover:bg-[#314c78] hover:underline"
              >
                Match to course
              </button>
            ) : (
              <span className="inline-flex shrink-0 items-center whitespace-nowrap rounded-full border border-[#2c3a55] bg-[#26334f] px-3 py-1 text-xs font-semibold text-[#c5d0e2]">
                First attempt
              </span>
            )
          ) : (
            <>
              <VerdictPill
                label={BASELINE_LABELS.prior}
                deltaS={priorDeltaS}
                currentS={currentTimeS}
                baselineS={priorTimeS}
              />
              <VerdictPill
                label={BASELINE_LABELS.all_time}
                deltaS={allTimeDeltaS}
                currentS={currentTimeS}
                baselineS={allTimeS}
              />
            </>
          )}
        </div>
      ) : null}
    </header>
  );
}
