'use client';

import React, { useMemo } from 'react';
import {
  DIRECTION_COLORS,
  METRIC_GROUPS,
  MINUS_SIGN,
  MISSING_VALUE,
  classifyDeltaDirection,
  computeDerivedComparison,
  computeEfficiencyFactor,
  deltaColor,
  formatDeltaWithDirection,
  formatDurationMSS,
  formatMetricValue,
  formatSignedDelta,
  getActivitySubjectLabel,
  getMetricDefinition,
  readSnapshotNumber,
  type MetricDefinition,
} from '@/lib/comparison-metrics';
import {
  BASELINE_LABELS,
  type ActivityMetricSnapshot,
  type ActivityReport,
  type ActivityReportSegment,
  type BaselineKey,
} from '@/lib/types/activity-report';
import { CoursePathChart } from './ActivityReportCharts';

export interface HeroCardProps {
  /** Loaded activity report. */
  report: ActivityReport;
  /** Optional callback if map rendering encounters an error. */
  onMapError?: (error: Error) => void;
  /** Optional click handler for the course outline chart to launch a race view. */
  onCourseOutlineClick?: () => void;
}

export interface BaselineChipsProps {
  /** Currently selected baseline chip. */
  value: BaselineKey;
  /** Called when the user picks a different baseline chip. */
  onChange: (next: BaselineKey) => void;
  /** Which baseline keys have data available for this activity. */
  available: Partial<Record<BaselineKey, boolean>>;
}

export interface SpeedFitnessEfficiencyCardProps {
  /** Current activity metric snapshot. */
  current: ActivityMetricSnapshot;
  /** Selected baseline metric snapshot, or null when unavailable. */
  baseline: ActivityMetricSnapshot | null;
  /** Display label of the selected baseline (e.g. 'Prior'). */
  baselineLabel: string;
}

export interface ScorecardCardProps {
  /** Current activity metric snapshot. */
  current: ActivityMetricSnapshot;
  /** Selected baseline metric snapshot, or null when unavailable. */
  baseline: ActivityMetricSnapshot | null;
  /** Display label of the selected baseline (e.g. 'Prior'). */
  baselineLabel: string;
  /** Comparable historical snapshots excluding the current run. */
  history: ActivityMetricSnapshot[];
  /** True when the activity has no prior/baseline comparison. */
  isFirstAttempt?: boolean;
  /** Raw activity type name used for the column header label (e.g. 'This walk'). */
  activityTypeName?: string | null;
}

export interface SegmentsCardProps {
  /** Matched course summary row, if any. */
  course: ActivityReportSegment | null;
  /** Crossed non-course segment rows. */
  segments: ActivityReportSegment[];
  /** Called when the user taps a course or segment row to open its leaderboard. */
  onSelectSegment: (segmentId: number) => void;
}

const BASELINE_ORDER: ReadonlyArray<BaselineKey> = [
  'prior',
  'best_cycle',
  'best_365',
  'all_time',
];

const METERS_TO_FEET = 3.28084;

function formatTileDelta(
  prefix: 'P' | 'B',
  text: string,
  color: string,
): React.JSX.Element {
  return (
    <span className="inline-flex items-center gap-0.5 text-[11px] tabular-nums">
      <span className="font-medium text-[#7f8fa8]">{prefix}</span>
      <span className="font-semibold" style={{ color }}>
        {text}
      </span>
    </span>
  );
}

/**
 * Compact filled-area elevation sparkline embedded inside the Elevation gain tile.
 */
function ElevationSparkline({ report }: { report: ActivityReport }): React.JSX.Element | null {
  const points = useMemo(() => {
    const aligned = report.aligned_series ?? [];
    if (aligned.length > 1) {
      const valid = aligned
        .filter((p) => typeof p.elevation_m === 'number' && Number.isFinite(p.elevation_m))
        .map((p) => ({ x: p.distance_m, y: p.elevation_m as number }));
      if (valid.length > 1) return valid;
    }
    const fallback = report.charts?.elevation ?? [];
    if (fallback.length > 1) {
      return fallback
        .filter((p) => typeof p.elevation_m === 'number' && Number.isFinite(p.elevation_m))
        .map((p) => ({ x: p.distance_m, y: p.elevation_m }));
    }
    return [];
  }, [report.aligned_series, report.charts?.elevation]);

  if (points.length < 2) return null;

  const width = 120;
  const height = 28;
  const padTop = 3;
  const padBottom = 1;

  let minX = Infinity;
  let maxX = -Infinity;
  let minY = Infinity;
  let maxY = -Infinity;
  for (const p of points) {
    if (p.x < minX) minX = p.x;
    if (p.x > maxX) maxX = p.x;
    if (p.y < minY) minY = p.y;
    if (p.y > maxY) maxY = p.y;
  }
  const spanX = Math.max(1e-6, maxX - minX);
  const spanY = Math.max(1e-6, maxY - minY);
  const drawH = height - padTop - padBottom;

  const coords = points.map((p) => {
    const px = ((p.x - minX) / spanX) * width;
    const py = padTop + (1 - (p.y - minY) / spanY) * drawH;
    return `${px.toFixed(1)},${py.toFixed(1)}`;
  });

  const linePath = `M ${coords.join(' L ')}`;
  const areaPath = `${linePath} L ${width},${height} L 0,${height} Z`;

  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      preserveAspectRatio="none"
      className="mt-1.5 h-7 w-full overflow-visible"
      aria-label="Elevation profile"
      role="img"
    >
      <path d={areaPath} fill="rgba(108, 178, 255, 0.22)" />
      <path d={linePath} fill="none" stroke="rgba(108, 178, 255, 0.72)" strokeWidth="1.4" />
    </svg>
  );
}

/**
 * Hero summary card: route map thumbnail on the left (directly on card surface,
 * with distance underneath) and a 2×2 metric grid on the right (Time, Pace/mi,
 * Avg HR with P/B deltas, and Elevation gain with embedded sparkline and no deltas).
 */
export function HeroCard({
  report,
  onMapError,
  onCourseOutlineClick,
}: HeroCardProps): React.JSX.Element {
  void onMapError;
  const hasGps =
    report.has_gps !== false &&
    Array.isArray(report.course_path) &&
    report.course_path.length > 1;
  const isFirstAttempt = Boolean(report.is_first_attempt);

  const cur = report.metrics ?? null;
  const prior = report.baselines?.prior?.metrics ?? null;
  const allTime = report.baselines?.all_time?.metrics ?? null;

  const timeDef = getMetricDefinition('elapsed_duration_s')!;
  const paceDef = getMetricDefinition('pace_s_per_mi')!;
  const hrDef = getMetricDefinition('avg_hr')!;

  const curTime = cur?.elapsed_duration_s ?? report.header.total_time_s ?? null;
  const curPace =
    cur?.pace_s_per_mi ??
    (report.header.distance_mi > 0 && report.header.total_time_s > 0
      ? report.header.total_time_s / report.header.distance_mi
      : null);
  const curHr = cur?.avg_hr ?? report.header.hr_median ?? null;
  const curElevFt =
    cur?.elevation_gain_ft ??
    (report.header.elevation_m_gain != null
      ? report.header.elevation_m_gain * METERS_TO_FEET
      : null);

  const distanceLabel =
    report.header.distance_display ||
    (report.header.distance_mi > 0 ? `${report.header.distance_mi.toFixed(1)} mi` : '');

  const timeP = formatDeltaWithDirection(timeDef, curTime, prior?.elapsed_duration_s);
  const timeB = formatDeltaWithDirection(timeDef, curTime, allTime?.elapsed_duration_s);
  const paceP = formatDeltaWithDirection(paceDef, curPace, prior?.pace_s_per_mi);
  const paceB = formatDeltaWithDirection(paceDef, curPace, allTime?.pace_s_per_mi);
  const hrP = formatDeltaWithDirection(hrDef, curHr, prior?.avg_hr);
  const hrB = formatDeltaWithDirection(hrDef, curHr, allTime?.avg_hr);

  return (
    <section
      className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3"
      aria-label="Activity hero summary"
    >
      <div className={hasGps ? 'grid grid-cols-[104px_1fr] gap-2.5 sm:grid-cols-[128px_1fr]' : 'block'}>
        {hasGps ? (
          <div className="flex flex-col items-center justify-between py-1">
            {onCourseOutlineClick ? (
              <button
                type="button"
                onClick={onCourseOutlineClick}
                aria-label="Open race view for this course"
                title="Open race view"
                className="group h-[118px] w-full cursor-pointer rounded-lg transition-colors hover:bg-[#26334f]/70 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#58a6ff]"
              >
                <CoursePathChart path={report.course_path} />
              </button>
            ) : (
              <div className="h-[118px] w-full">
                <CoursePathChart path={report.course_path} />
              </div>
            )}
            {distanceLabel ? (
              <span className="mt-1 text-base font-bold text-[#e8edf5] tabular-nums">
                {distanceLabel}
              </span>
            ) : null}
          </div>
        ) : null}

        <div className="grid grid-cols-2 gap-2">
          {/* Time */}
          <div className="flex flex-col justify-between rounded-xl bg-[#26334f] px-2.5 py-2">
            <span className="text-[11px] font-medium text-[#a9b8cf]">Time</span>
            <span className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums">
              {formatDurationMSS(curTime)}
            </span>
            {!isFirstAttempt ? (
              <div className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-0.5">
                {formatTileDelta('P', timeP.text, timeP.color)}
                {formatTileDelta('B', timeB.text, timeB.color)}
              </div>
            ) : null}
          </div>

          {/* Pace */}
          <div className="flex flex-col justify-between rounded-xl bg-[#26334f] px-2.5 py-2">
            <span className="text-[11px] font-medium text-[#a9b8cf]">Pace /mi</span>
            <span className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums">
              {curPace != null ? `${formatDurationMSS(curPace)}` : MISSING_VALUE}
            </span>
            {!isFirstAttempt ? (
              <div className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-0.5">
                {formatTileDelta('P', paceP.text, paceP.color)}
                {formatTileDelta('B', paceB.text, paceB.color)}
              </div>
            ) : null}
          </div>

          {/* Avg HR */}
          <div className="flex flex-col justify-between rounded-xl bg-[#26334f] px-2.5 py-2">
            <span className="text-[11px] font-medium text-[#a9b8cf]">Avg HR</span>
            <span className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums">
              {curHr != null ? `${Math.round(curHr)}` : MISSING_VALUE}
            </span>
            {!isFirstAttempt ? (
              <div className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-0.5">
                {formatTileDelta('P', hrP.text, hrP.color)}
                {formatTileDelta('B', hrB.text, hrB.color)}
              </div>
            ) : null}
          </div>

          {/* Elevation gain + compact sparkline (no P/B deltas) */}
          <div className="flex flex-col justify-between rounded-xl bg-[#26334f] px-2.5 py-2">
            <div>
              <span className="text-[11px] font-medium text-[#a9b8cf]">Elevation gain</span>
              <div className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums">
                {curElevFt != null ? `${Math.round(curElevFt)} ft` : MISSING_VALUE}
              </div>
            </div>
            <ElevationSparkline report={report} />
          </div>
        </div>
      </div>
    </section>
  );
}

/**
 * Single-select baseline chips driving the Speed/Fitness/Efficiency card
 * and the blended Scorecard.
 */
export function BaselineChips({
  value,
  onChange,
  available,
}: BaselineChipsProps): React.JSX.Element {
  return (
    <nav
      aria-label="Comparison baseline"
      className="flex flex-wrap items-center gap-1.5"
    >
      <span className="mr-0.5 text-xs font-medium text-[#7f8fa8]">vs</span>
      {BASELINE_ORDER.map((key) => {
        const isSelected = value === key;
        const isAvailable = Boolean(available[key]);
        return (
          <button
            key={key}
            type="button"
            disabled={!isAvailable}
            aria-pressed={isSelected}
            onClick={() => onChange(key)}
            className={
              isSelected
                ? 'min-h-[40px] rounded-xl bg-[#2f6df6] px-3 text-xs font-semibold text-white transition-colors sm:text-sm'
                : 'min-h-[40px] rounded-xl border border-[#2c3a55] bg-[#1c2740] px-3 text-xs font-semibold text-[#e8edf5] transition-colors hover:bg-[#26334f] disabled:cursor-not-allowed disabled:opacity-40 sm:text-sm'
            }
          >
            {BASELINE_LABELS[key]}
          </button>
        );
      })}
    </nav>
  );
}

function RatioTrack({
  pct,
  color,
  label,
}: {
  pct: number | null;
  color: string;
  label: string;
}) {
  const clampedFill = pct != null ? Math.max(0, Math.min(100, pct)) : 0;

  return (
    <div
      className="relative mt-1.5 h-2 w-full overflow-hidden rounded-full bg-[#0f1729]"
      role="progressbar"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={pct != null ? Math.round(Math.min(100, pct)) : 0}
    >
      {pct != null ? (
        <div
          className="h-full rounded-full transition-[width] duration-150 motion-reduce:transition-none"
          style={{ width: `${clampedFill}%`, backgroundColor: color }}
        />
      ) : null}
    </div>
  );
}

/**
 * Compact 3-column derived comparison card (never wraps on mobile):
 * Speed %, Fitness (VO2 max & Resting HR deltas), and Efficiency % with raw EF caption,
 * plus a one-line summary sentence.
 */
export function SpeedFitnessEfficiencyCard({
  current,
  baseline,
  baselineLabel,
}: SpeedFitnessEfficiencyCardProps): React.JSX.Element {
  const derived = useMemo(
    () => computeDerivedComparison(current, baseline),
    [current, baseline],
  );

  const vo2Def = getMetricDefinition('vo2_max_value')!;
  const rhrDef = getMetricDefinition('resting_hr_asleep')!;
  const vo2Delta = formatDeltaWithDirection(
    vo2Def,
    current.vo2_max_value,
    baseline?.vo2_max_value,
  );
  const rhrDelta = formatDeltaWithDirection(
    rhrDef,
    current.resting_hr_asleep,
    baseline?.resting_hr_asleep,
  );

  const speedColor =
    derived.speedPct == null
      ? DIRECTION_COLORS.noData
      : derived.speedPct >= 100
        ? DIRECTION_COLORS.better
        : DIRECTION_COLORS.worse;

  const effColor =
    derived.efficiencyPct == null
      ? DIRECTION_COLORS.noData
      : derived.efficiencyPct >= 100
        ? DIRECTION_COLORS.better
        : DIRECTION_COLORS.worse;

  const speedDiff = derived.speedPct != null ? Math.round(derived.speedPct - 100) : null;
  const effDiff = derived.efficiencyPct != null ? Math.round(derived.efficiencyPct - 100) : null;

  const formatRelPct = (diff: number | null) => {
    if (diff == null) return MISSING_VALUE;
    const prefix = diff < 0 ? MINUS_SIGN : diff > 0 ? '+' : '';
    return `${prefix}${Math.abs(diff)}% vs ${baselineLabel}`;
  };

  return (
    <section
      className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3"
      aria-label={`Speed, fitness, and efficiency versus ${baselineLabel}`}
    >
      <div className="mb-2.5 flex items-baseline justify-between gap-2">
        <h2 className="text-sm font-semibold text-[#e8edf5]">
          Speed · Fitness · Efficiency
        </h2>
        <span className="text-[11px] text-[#a9b8cf]">vs {baselineLabel}</span>
      </div>

      <div className="grid grid-cols-3 gap-1.5 sm:gap-2.5">
        {/* Speed */}
        <div className="flex min-w-0 flex-col rounded-xl bg-[#26334f] p-2 sm:p-2.5">
          <div className="text-[10px] font-medium text-[#a9b8cf] sm:text-[11px]">Speed</div>
          <div className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums sm:text-xl">
            {derived.speedPct != null ? `${Math.round(derived.speedPct)}%` : MISSING_VALUE}
          </div>
          <RatioTrack
            pct={derived.speedPct}
            color={speedColor}
            label={`Speed percent versus ${baselineLabel}`}
          />
          <div
            className="mt-1.5 truncate text-[10px] font-semibold tabular-nums"
            style={{ color: speedColor }}
          >
            {formatRelPct(speedDiff)}
          </div>
          <div className="truncate text-[10px] text-[#a9b8cf] tabular-nums">
            {current.pace_s_per_mi != null && baseline?.pace_s_per_mi != null
              ? `${formatDurationMSS(current.pace_s_per_mi)} vs ${formatDurationMSS(baseline.pace_s_per_mi)}`
              : MISSING_VALUE}
          </div>
        </div>

        {/* Fitness */}
        <div className="flex min-w-0 flex-col rounded-xl bg-[#26334f] p-2 sm:p-2.5">
          <div className="text-[10px] font-medium text-[#a9b8cf] sm:text-[11px]">Fitness</div>
          <div className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums sm:text-xl">
            {current.vo2_max_value != null
              ? current.vo2_max_value.toFixed(1)
              : MISSING_VALUE}
          </div>
          <div className="mt-1.5 flex flex-col gap-0.5 text-[10px] tabular-nums">
            <span className="truncate font-semibold" style={{ color: vo2Delta.color }}>
              {vo2Delta.direction === 'better'
                ? '▲ '
                : vo2Delta.direction === 'worse'
                  ? '▼ '
                  : ''}
              {vo2Delta.text} VO2
            </span>
            <span className="truncate font-semibold" style={{ color: rhrDelta.color }}>
              {rhrDelta.direction === 'better'
                ? '▼ '
                : rhrDelta.direction === 'worse'
                  ? '▲ '
                  : ''}
              {rhrDelta.text} rest HR
            </span>
            <span className="truncate text-[#a9b8cf]">
              RHR{' '}
              {current.resting_hr_asleep != null
                ? Math.round(current.resting_hr_asleep)
                : MISSING_VALUE}
            </span>
          </div>
        </div>

        {/* Efficiency */}
        <div className="flex min-w-0 flex-col rounded-xl bg-[#26334f] p-2 sm:p-2.5">
          <div className="text-[10px] font-medium text-[#a9b8cf] sm:text-[11px]">
            Efficiency
          </div>
          <div className="mt-0.5 text-lg font-bold leading-tight text-[#e8edf5] tabular-nums sm:text-xl">
            {derived.efficiencyPct != null
              ? `${Math.round(derived.efficiencyPct)}%`
              : MISSING_VALUE}
          </div>
          <RatioTrack
            pct={derived.efficiencyPct}
            color={effColor}
            label={`Efficiency percent versus ${baselineLabel}`}
          />
          <div
            className="mt-1.5 truncate text-[10px] font-semibold tabular-nums"
            style={{ color: effColor }}
          >
            {formatRelPct(effDiff)}
          </div>
          <div className="truncate text-[10px] text-[#a9b8cf] tabular-nums">
            {derived.efCurrent != null && derived.efBaseline != null
              ? `EF ${derived.efCurrent.toFixed(2)} vs ${derived.efBaseline.toFixed(2)}`
              : derived.efCurrent != null
                ? `EF ${derived.efCurrent.toFixed(2)}`
                : 'No HR'}
          </div>
        </div>
      </div>

      {derived.summarySentence ? (
        <p className="mt-2.5 text-xs text-[#c5d0e2] sm:text-sm">{derived.summarySentence}</p>
      ) : null}
    </section>
  );
}

interface BlendedRow {
  key: string;
  label: string;
  unit: string;
  valueText: string;
  deltaText: string;
  delta: number | null;
  ratio: number | null;
  direction: 'better' | 'worse' | 'neutral';
  color: string;
  isNeutral: boolean;
}

const EFFICIENCY_DEF: MetricDefinition = {
  key: 'avg_hr',
  label: 'Efficiency',
  unit: 'EF',
  betterWhen: 'higher',
  neutralBand: 0.01,
  group: 'performance',
  format: 'dec2',
};

const SCORECARD_EXCLUDED_KEYS = new Set<string>(['elevation_gain_ft']);

/**
 * Unified Scorecard blended with all 6 metric groups (Performance, Running form,
 * Conditions, Fitness and body, Load and recovery, Nutrition), matching the wireframe.
 * Each metric's diverging bar scales proportionally to the recorded min–max range
 * for that metric across history, current, and baseline snapshots.
 */
export function ScorecardCard({
  current,
  baseline,
  baselineLabel,
  history,
  isFirstAttempt = false,
  activityTypeName,
}: ScorecardCardProps): React.JSX.Element {
  const subjectLabel = getActivitySubjectLabel(activityTypeName);
  const groupedRows = useMemo(() => {
    const groups = METRIC_GROUPS.map((group) => {
      const defs = group.metrics;
      const rows: BlendedRow[] = [];

      const pushMetricRow = (
        key: string,
        label: string,
        unit: string,
        def: MetricDefinition,
        curVal: number | null,
        baseVal: number | null,
        readHist: (s: ActivityMetricSnapshot) => number | null,
        overrideDeltaText?: string,
      ) => {
        if (SCORECARD_EXCLUDED_KEYS.has(key)) {
          return;
        }
        const delta =
          baseline && curVal != null && baseVal != null ? curVal - baseVal : null;
        // Skip metrics absent in both the current activity and the comparison event.
        if (curVal == null && baseVal == null) {
          return;
        }

        // Compute the full min–max range recorded for this metric across history, current, and baseline.
        let ratio: number | null = null;
        if (delta != null) {
          const vals: number[] = [];
          for (const item of history) {
            const v = readHist(item);
            if (typeof v === 'number' && Number.isFinite(v)) {
              vals.push(v);
            }
          }
          if (curVal != null && Number.isFinite(curVal)) vals.push(curVal);
          if (baseVal != null && Number.isFinite(baseVal)) vals.push(baseVal);

          if (vals.length >= 2) {
            const minV = Math.min(...vals);
            const maxV = Math.max(...vals);
            const range = maxV - minV;
            if (range > 1e-9) {
              ratio = Math.max(-1, Math.min(1, delta / range));
            } else {
              ratio = 0;
            }
          } else {
            ratio = 0;
          }
        }

        const direction = classifyDeltaDirection(def, delta);
        const isNeutral = direction === 'neutral' || def.betterWhen === 'none';
        const color =
          delta == null
            ? DIRECTION_COLORS.noData
            : isNeutral
              ? DIRECTION_COLORS.neutral
              : deltaColor(direction);

        rows.push({
          key,
          label,
          unit,
          valueText: formatMetricValue(def, curVal, { includeUnit: false }),
          deltaText: overrideDeltaText ?? formatSignedDelta(def, delta),
          delta,
          ratio,
          direction,
          color,
          isNeutral,
        });
      };

      for (const def of defs) {
        pushMetricRow(
          def.key,
          def.label,
          def.unit,
          def,
          readSnapshotNumber(current, def.key),
          baseline ? readSnapshotNumber(baseline, def.key) : null,
          (s) => readSnapshotNumber(s, def.key),
        );
      }

      // Add Efficiency EF row at the end of Performance to match the wireframe.
      if (group.key === 'performance') {
        const curEf = computeEfficiencyFactor(current);
        const baseEf = baseline ? computeEfficiencyFactor(baseline) : null;
        const pctEf =
          curEf != null && baseEf != null && baseEf > 0
            ? ((curEf - baseEf) / baseEf) * 100
            : null;
        const pctLabel =
          pctEf == null
            ? MISSING_VALUE
            : `${Math.round(pctEf) < 0 ? MINUS_SIGN : Math.round(pctEf) > 0 ? '+' : ''}${Math.abs(Math.round(pctEf))}%`;
        pushMetricRow(
          'efficiency_factor',
          'Efficiency',
          'EF',
          EFFICIENCY_DEF,
          curEf,
          baseEf,
          (s) => computeEfficiencyFactor(s),
          pctLabel,
        );
      }

      return { key: group.key, label: group.label, rows };
    }).filter((g) => g.rows.length > 0);

    return groups;
  }, [current, baseline, history]);

  return (
    <section
      className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3"
      aria-label={`Scorecard versus ${baselineLabel}`}
    >
      <div className="mb-2 flex items-baseline justify-between gap-2">
        <h2 className="text-sm font-semibold text-[#e8edf5]">
          {isFirstAttempt ? 'Activity metrics' : `Scorecard vs ${baselineLabel}`}
        </h2>
      </div>

      {/* Column headers */}
      <div className="mb-1 grid grid-cols-[minmax(88px,1.25fr)_56px_1fr_54px] items-center gap-2 border-b border-[#2c3a55]/70 pb-1.5 text-[10px] font-medium uppercase tracking-wide text-[#7f8fa8]">
        <span>Metric</span>
        <span className="text-right whitespace-nowrap">{subjectLabel}</span>
        <span className="text-center" aria-hidden="true" />
        {!isFirstAttempt ? (
          <span className="text-right whitespace-nowrap">Δ {baselineLabel}</span>
        ) : (
          <span />
        )}
      </div>

      <div className="flex flex-col gap-3">
        {groupedRows.map((group) => (
          <div key={group.key}>
            <h3 className="mb-1 text-[11px] font-semibold text-[#a9b8cf]">{group.label}</h3>
            <div className="flex flex-col divide-y divide-[#2c3a55]/35">
              {group.rows.map((row) => {
                const isMissing = row.delta == null;
                const clampedRatio =
                  row.ratio != null && Number.isFinite(row.ratio)
                    ? Math.max(-1, Math.min(1, row.ratio))
                    : 0;
                const halfPct = Math.abs(clampedRatio) * 50;
                const isPos = clampedRatio >= 0;
                const barWidth = isMissing
                  ? '0px'
                  : Math.abs(clampedRatio) < 0.02
                    ? '2px'
                    : `max(2px, ${halfPct.toFixed(2)}%)`;

                return (
                  <div
                    key={row.key}
                    className="grid grid-cols-[minmax(88px,1.25fr)_56px_1fr_54px] items-center gap-2 py-1.5"
                  >
                    <div className="min-w-0 truncate text-xs text-[#e8edf5]">
                      <span className="font-medium">{row.label}</span>
                      {row.unit ? (
                        <span className="ml-1 text-[10px] text-[#7f8fa8]">{row.unit}</span>
                      ) : null}
                    </div>

                    <span className="text-right text-xs font-semibold text-[#e8edf5] tabular-nums">
                      {row.valueText}
                    </span>

                    <div className="relative flex h-4 items-center">
                      {!isFirstAttempt ? (
                        <>
                          <div className="h-1 w-full rounded-full bg-[#0f1729]" />
                          <span
                            className="absolute bottom-0.5 left-1/2 top-0.5 w-px -translate-x-1/2 bg-[#c5d0e2]/35"
                            aria-hidden="true"
                          />
                          {!isMissing ? (
                            <div
                              className={`absolute h-2 transition-[width,left,right] duration-150 motion-reduce:transition-none ${isPos ? 'rounded-r-sm' : 'rounded-l-sm'}`}
                              style={{
                                backgroundColor: row.color,
                                width: barWidth,
                                ...(isPos ? { left: '50%' } : { right: '50%' }),
                              }}
                            />
                          ) : null}
                        </>
                      ) : null}
                    </div>

                    <span
                      className="text-right text-xs font-semibold tabular-nums"
                      style={{ color: isMissing ? DIRECTION_COLORS.noData : row.color }}
                    >
                      {!isFirstAttempt ? row.deltaText : ''}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>
        ))}
      </div>
    </section>
  );
}

/**
 * Segments card showing only crossed non-course sub-segments (`is_course = false`)
 * with rank underneath the name, a shared-scale Δ Prior bar (left = faster,
 * right = slower), Δ Prior, and Δ Best (All-time).
 */
export function SegmentsCard({
  course,
  segments,
  onSelectSegment,
}: SegmentsCardProps): React.JSX.Element | null {
  void course;
  const timeDef = getMetricDefinition('elapsed_duration_s')!;

  const subSegments = useMemo(
    () => segments.filter((s) => !s.is_course),
    [segments],
  );

  const barCap = useMemo(() => {
    let maxAbs = 0;
    for (const seg of subSegments) {
      if (typeof seg.prior_delta_s === 'number' && Number.isFinite(seg.prior_delta_s)) {
        maxAbs = Math.max(maxAbs, Math.abs(seg.prior_delta_s));
      }
      if (typeof seg.best_delta_s === 'number' && Number.isFinite(seg.best_delta_s)) {
        maxAbs = Math.max(maxAbs, Math.abs(seg.best_delta_s));
      }
    }
    return Math.max(10, maxAbs);
  }, [subSegments]);

  if (subSegments.length === 0) {
    return null;
  }

  const renderDeltaText = (delta: number | null) => {
    if (delta == null) {
      return <span className="text-[#7f8fa8]">{MISSING_VALUE}</span>;
    }
    const dir = classifyDeltaDirection(timeDef, delta);
    return (
      <span style={{ color: deltaColor(dir) }}>
        {formatSignedDelta(timeDef, delta)}
      </span>
    );
  };

  return (
    <section
      className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3"
      aria-label="Segment comparisons"
    >
      <div className="mb-2 flex items-baseline justify-between gap-2">
        <h2 className="text-sm font-semibold text-[#e8edf5]">Segments</h2>
        <span className="text-[10px] text-[#7f8fa8]">
          bars = time vs Prior · left is faster
        </span>
      </div>

      <div className="mb-1 flex items-center justify-end gap-3 px-1 text-[10px] font-medium text-[#7f8fa8]">
        <span className="w-12 text-right">Δ Prior</span>
        <span className="w-12 text-right">Δ Best</span>
      </div>

      <div className="flex flex-col gap-1">
        {subSegments.map((seg) => {
              const dPrior = seg.prior_delta_s;
              const dir = classifyDeltaDirection(timeDef, dPrior);
              const color = deltaColor(dir);
              const absRatio =
                dPrior != null && barCap > 0
                  ? Math.min(1, Math.abs(dPrior) / barCap)
                  : 0;
              // Left is faster (negative delta), right is slower (positive delta) per wireframe.
              const isFaster = dPrior != null && dPrior < 0;

              return (
                <button
                  key={seg.segment_id}
                  type="button"
                  onClick={() => onSelectSegment(seg.segment_id)}
                  className="grid min-h-[42px] w-full grid-cols-[minmax(96px,1.2fr)_1fr_48px_48px] items-center gap-2.5 rounded-lg px-1 py-1 text-left transition-colors hover:bg-[#26334f]/60"
                >
                  <div className="min-w-0">
                    <div className="truncate text-xs font-medium text-[#e8edf5]">
                      {seg.name}
                    </div>
                    <div className="text-[10px] text-[#7f8fa8] tabular-nums">
                      {seg.all_time_rank != null && seg.total_attempts > 0
                        ? `${seg.all_time_rank}/${seg.total_attempts}`
                        : MISSING_VALUE}
                    </div>
                  </div>

                  <div className="relative flex h-4 items-center">
                    <div className="h-1.5 w-full rounded-full bg-[#0f1729]" />
                    <span
                      className="absolute bottom-0.5 left-1/2 top-0.5 w-px -translate-x-1/2 bg-[#c5d0e2]/35"
                      aria-hidden="true"
                    />
                    {dPrior != null ? (
                      <div
                        className={`absolute h-2 ${isFaster ? 'rounded-l-sm' : 'rounded-r-sm'}`}
                        style={{
                          backgroundColor: color,
                          width: `max(3px, ${(absRatio * 50).toFixed(2)}%)`,
                          ...(isFaster ? { right: '50%' } : { left: '50%' }),
                        }}
                      />
                    ) : null}
                  </div>

                  <div className="text-right text-xs font-semibold tabular-nums">
                    {renderDeltaText(seg.prior_delta_s)}
                  </div>
                  <div className="text-right text-xs font-semibold tabular-nums">
                    {renderDeltaText(seg.best_delta_s)}
                  </div>
                </button>
              );
            })}
          </div>
    </section>
  );
}
