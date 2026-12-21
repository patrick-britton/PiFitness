'use client';

import React, { useMemo, useState } from 'react';
import {
  formatBucketSizeLabel,
  niceDurationBucketSize,
} from '@/lib/chart-scaling';
import {
  DIRECTION_COLORS,
  MISSING_VALUE,
  formatDurationMSS,
  getActivitySubjectLabel,
} from '@/lib/comparison-metrics';
import type { ActivityEffortPoint } from '@/lib/types/activity-report';

export interface EffortDistributionChartProps {
  /** Distinct historical efforts on the course. */
  efforts: ActivityEffortPoint[];
  /** Currently displayed activity id. */
  currentActivityId: number;
  /** Raw activity type name used for the highlighted effort label. */
  activityTypeName?: string | null;
}

function formatEffortDate(isoUtc: string | null): string {
  if (!isoUtc) return MISSING_VALUE;
  const date = new Date(isoUtc);
  if (Number.isNaN(date.getTime())) return MISSING_VALUE;
  return date.toLocaleDateString(undefined, {
    day: 'numeric',
    month: 'short',
    year: 'numeric',
  });
}

/**
 * Dynamically bucketed proportional histogram of distinct course efforts.
 * Uses clock-friendly bucket sizes (1s..1h+) so both short sprints and long
 * courses display a clean, readable distribution. The bar containing the
 * current activity highlights its rank position.
 */
export function EffortDistributionChart({
  efforts,
  currentActivityId,
  activityTypeName,
}: EffortDistributionChartProps): React.JSX.Element {
  const [selectedId, setSelectedId] = useState<number | null>(currentActivityId);
  const subjectLabel = getActivitySubjectLabel(activityTypeName);

  const { buckets, bucketSizeS } = useMemo(() => {
    const valid = (efforts ?? []).filter(
      (e) =>
        typeof e.elapsed_duration_s === 'number' &&
        Number.isFinite(e.elapsed_duration_s),
    );
    if (valid.length === 0) return { buckets: [], bucketSizeS: 60 };

    let minDur = Infinity;
    let maxDur = -Infinity;
    for (const e of valid) {
      if (e.elapsed_duration_s < minDur) minDur = e.elapsed_duration_s;
      if (e.elapsed_duration_s > maxDur) maxDur = e.elapsed_duration_s;
    }

    const stepS = niceDurationBucketSize(Math.max(0, maxDur - minDur), 14);
    const grouped = new Map<number, ActivityEffortPoint[]>();
    for (const effort of valid) {
      const bucketStart = Math.floor(effort.elapsed_duration_s / stepS) * stepS;
      const list = grouped.get(bucketStart) ?? [];
      list.push(effort);
      grouped.set(bucketStart, list);
    }

    if (grouped.size === 0) return { buckets: [], bucketSizeS: stepS };
    const keys = [...grouped.keys()].sort((a, b) => a - b);
    const minStart = keys[0];
    const maxStart = keys[keys.length - 1];

    const out: Array<{ startS: number; items: ActivityEffortPoint[] }> = [];
    for (let s = minStart; s <= maxStart; s += stepS) {
      const items = (grouped.get(s) ?? []).sort(
        (a, b) => a.elapsed_duration_s - b.elapsed_duration_s,
      );
      out.push({ startS: s, items });
    }
    return { buckets: out, bucketSizeS: stepS };
  }, [efforts]);

  const bucketLabel = formatBucketSizeLabel(bucketSizeS);
  const formatTick = (startS: number): string =>
    bucketSizeS % 60 === 0
      ? `${Math.round(startS / 60)}m`
      : formatDurationMSS(startS);

  const maxStack = useMemo(
    () => Math.max(1, ...buckets.map((b) => b.items.length)),
    [buckets],
  );

  const selectedEffort = useMemo(
    () => efforts.find((e) => e.activity_id === selectedId) ?? null,
    [efforts, selectedId],
  );

  const MAX_STACK_AREA_PX = 108;
  const labelStride = Math.max(1, Math.ceil(buckets.length / 7));
  const gapClass =
    buckets.length <= 12
      ? 'gap-1.5'
      : buckets.length <= 20
        ? 'gap-1'
        : 'gap-[2px]';

  const xTicks = useMemo(() => {
    if (buckets.length === 0) return [];
    const lastIdx = buckets.length - 1;
    const ticks: Array<{ idx: number; startS: number; align: 'left' | 'center' | 'right' }> = [];
    const guardEdgeOverlap = buckets.length > 7;
    for (let idx = 0; idx < buckets.length; idx += 1) {
      if (idx === 0) {
        ticks.push({ idx, startS: buckets[idx].startS, align: 'left' });
      } else if (idx === lastIdx) {
        ticks.push({ idx, startS: buckets[idx].startS, align: 'right' });
      } else if (
        idx % labelStride === 0 &&
        (!guardEdgeOverlap || lastIdx - idx >= Math.max(2, Math.ceil(labelStride * 0.6)))
      ) {
        ticks.push({ idx, startS: buckets[idx].startS, align: 'center' });
      }
    }
    return ticks;
  }, [buckets, labelStride]);

  if (buckets.length === 0) {
    return (
      <section
        className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3"
        aria-label="Effort distribution"
      >
        <h2 className="text-sm font-semibold text-[#e8edf5]">Effort distribution</h2>
        <p className="mt-2 text-sm text-[#a9b8cf]">No comparable course efforts yet.</p>
      </section>
    );
  }

  return (
    <section
      className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3"
      aria-label={`Effort distribution histogram in ${bucketLabel} buckets`}
    >
      <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="text-sm font-semibold text-[#e8edf5]">Effort distribution</h2>
        <span className="text-[11px] text-[#a9b8cf]">
          {efforts.length} {efforts.length === 1 ? 'effort' : 'efforts'} · {bucketLabel} buckets
        </span>
      </div>

      {/* Zero-scroll flex container: every bucket shares the card width equally */}
      <div className="w-full px-0.5">
        <div
          className={`flex w-full items-end pt-1 ${gapClass}`}
          style={{ height: `${MAX_STACK_AREA_PX}px` }}
        >
          {buckets.map((bucket) => {
            const count = bucket.items.length;
            const currentIdx = bucket.items.findIndex(
              (e) => e.is_current || e.activity_id === currentActivityId,
            );
            const selectedIdx = bucket.items.findIndex(
              (e) => e.activity_id === selectedId,
            );
            const hasCurrent = currentIdx >= 0;
            const hasSelected = selectedIdx >= 0;
            const barPct = count > 0 ? Math.max(3, (count / maxStack) * 100) : 0;
            const targetEffort =
              hasCurrent
                ? bucket.items[currentIdx]
                : count > 0
                  ? bucket.items[Math.floor(count / 2)]
                  : null;
            const markerBottomPct =
              hasCurrent && count > 0 ? (currentIdx / count) * 100 : 0;
            const barTitle = `${formatTick(bucket.startS)} bucket: ${count} ${count === 1 ? 'effort' : 'efforts'}`;

            return (
              <div
                key={bucket.startS}
                className="flex h-full min-w-0 flex-1 items-end justify-center"
              >
                {count > 0 && targetEffort ? (
                  <button
                    type="button"
                    onClick={() => setSelectedId(targetEffort.activity_id)}
                    aria-label={barTitle}
                    aria-pressed={hasSelected}
                    title={barTitle}
                    className="relative w-full rounded-t-[2px] border-x border-t p-0 transition-colors hover:brightness-110 focus:outline-none focus:ring-1 focus:ring-[#2f6df6]"
                    style={{
                      height: `${barPct.toFixed(2)}%`,
                      backgroundColor: hasCurrent ? '#314c78' : '#3a4a68',
                      borderColor: hasSelected
                        ? '#e8edf5'
                        : hasCurrent
                          ? DIRECTION_COLORS.better
                          : '#4a5c7e',
                    }}
                  >
                    {hasCurrent ? (
                      <span
                        aria-hidden="true"
                        className="absolute inset-x-0 h-[3px] -translate-y-1/2 rounded-full"
                        style={{
                          bottom: `${markerBottomPct.toFixed(2)}%`,
                          backgroundColor: DIRECTION_COLORS.better,
                        }}
                      />
                    ) : null}
                  </button>
                ) : null}
              </div>
            );
          })}
        </div>

        {/* Dedicated x-axis row so edge labels never clip inside narrow columns */}
        <div className="relative mt-1.5 h-3.5 w-full">
          {xTicks.map((tick) => {
            const posPct =
              buckets.length > 0
                ? ((tick.idx + 0.5) / buckets.length) * 100
                : 0;
            const style: React.CSSProperties =
              tick.align === 'left'
                ? { left: 0 }
                : tick.align === 'right'
                  ? { right: 0 }
                  : { left: `${posPct.toFixed(2)}%`, transform: 'translateX(-50%)' };
            return (
              <span
                key={tick.startS}
                className="absolute top-0 whitespace-nowrap text-[9px] leading-none text-[#7f8fa8] tabular-nums"
                style={style}
              >
                {formatTick(tick.startS)}
              </span>
            );
          })}
        </div>
      </div>

      <div className="mt-2 flex flex-wrap items-center justify-between gap-2 rounded-xl bg-[#26334f] px-3 py-2 text-xs">
        {selectedEffort ? (
          <>
            <div className="flex flex-wrap items-center gap-2 text-[#e8edf5] tabular-nums">
              <span className="font-semibold">
                {formatEffortDate(selectedEffort.start_time_utc)}
              </span>
              <span className="text-[#a9b8cf]">·</span>
              <span>{formatDurationMSS(selectedEffort.elapsed_duration_s)}</span>
              {selectedEffort.rank != null ? (
                <>
                  <span className="text-[#a9b8cf]">·</span>
                  <span className="text-[#c5d0e2]">Rank {selectedEffort.rank}</span>
                </>
              ) : null}
            </div>
            <div className="flex items-center gap-1.5 text-[11px] font-semibold">
              {selectedEffort.is_current || selectedEffort.activity_id === currentActivityId ? (
                <span style={{ color: DIRECTION_COLORS.better }}>{subjectLabel}</span>
              ) : null}
              {selectedEffort.is_prior ? (
                <span className="text-[#c5d0e2]">Prior</span>
              ) : null}
              {selectedEffort.is_all_time ? (
                <span className="text-[#ffd166]">All-time</span>
              ) : null}
            </div>
          </>
        ) : (
          <span className="text-[#a9b8cf]">Tap any block to inspect an effort.</span>
        )}
      </div>
    </section>
  );
}
