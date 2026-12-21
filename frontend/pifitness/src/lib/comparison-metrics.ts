/**
 * Pure comparison metrics catalog, formatting, derived comparisons, and
 * scorecard normalization (no React, no DOM).
 *
 * Sign convention: delta = this run − baseline. Negative values always render
 * with a true minus sign ("−"). Color encodes direction only:
 *   - better:  #6cb2ff (blue)
 *   - worse:   #ff9f5a (orange)
 *   - neutral: #c5d0e2 (gray)
 * Never use green/red for good/bad.
 */

import { divergingCap } from './chart-scaling';
import type { ActivityMetricSnapshot } from './types/activity-report';

/** Shared palette constants for delta direction and missing values. */
export const DIRECTION_COLORS = {
  better: '#6cb2ff',
  worse: '#ff9f5a',
  neutral: '#c5d0e2',
  noData: '#7f8fa8',
} as const;

/** True mathematical minus sign (U+2212). */
export const MINUS_SIGN = '−';

/** Displayed when a value or delta is null/missing. */
export const MISSING_VALUE = '–';

/** Displayed when the device did not record a metric for a run. */
export const UNRECORDED_VALUE = 'n/a';

/**
 * Return the human-readable column label for the current activity type.
 * Running and trail running both use "This run"; unknown types abbreviate to "This acti.".
 */
export function getActivitySubjectLabel(activityTypeName?: string | null): string {
  const lower = (activityTypeName ?? '').toLowerCase();
  if (lower.includes('walk')) return 'This walk';
  if (lower.includes('hike') || lower.includes('hik')) return 'This hike';
  if (lower.includes('run')) return 'This run';
  return 'This acti.';
}

const METERS_PER_MILE = 1609.344;
const MIN_COMPARABLE_RUNS = 8;
const MAX_COMPARABLE_HISTORY = 30;
const MAD_SCALE = 1.4826;

export type DeltaDirection = 'better' | 'worse' | 'neutral';
export type BetterWhen = 'lower' | 'higher' | 'none';
export type MetricGroupKey =
  | 'performance'
  | 'running_form'
  | 'conditions'
  | 'fitness_body'
  | 'load_recovery'
  | 'nutrition';

export type MetricValueFormat =
  | 'duration_s'
  | 'pace_s_per_mi'
  | 'hours_hm'
  | 'int'
  | 'dec1'
  | 'dec2';

export type MetricKey = keyof ActivityMetricSnapshot & string;

export interface MetricDefinition {
  key: MetricKey;
  label: string;
  unit: string;
  betterWhen: BetterWhen;
  neutralBand: number | null;
  group: MetricGroupKey;
  format: MetricValueFormat;
}

export interface MetricGroupDefinition {
  key: MetricGroupKey;
  label: string;
  metrics: MetricDefinition[];
}

export interface DerivedComparisonResult {
  speedPct: number | null;
  efCurrent: number | null;
  efBaseline: number | null;
  efficiencyPct: number | null;
  summarySentence: string;
}

export interface FormattedDelta {
  delta: number | null;
  text: string;
  direction: DeltaDirection;
  color: string;
}

export interface ScorecardRow {
  key: string;
  label: string;
  unit: string;
  current: number | null;
  baseline: number | null;
  delta: number | null;
  pctChange: number | null;
  normalized: number | null;
  clampedValue: number;
  overflow: 'neg' | 'pos' | null;
  direction: DeltaDirection;
  color: string;
  isNeutral: boolean;
  deltaLabel: string;
  pctLabel: string;
  nativeLabel: string;
}

export interface ScorecardResult {
  mode: 'mad' | 'pct';
  cap: number;
  ticks: number[];
  rows: ScorecardRow[];
}

/** Full 6-group metric catalog for the All Metrics tables (including Nutrition). */
export const METRIC_CATALOG: ReadonlyArray<MetricDefinition> = [
  // Performance
  { key: 'elapsed_duration_s', label: 'Time', unit: '', betterWhen: 'lower', neutralBand: 2, group: 'performance', format: 'duration_s' },
  { key: 'pace_s_per_mi', label: 'Pace', unit: '/mi', betterWhen: 'lower', neutralBand: 3, group: 'performance', format: 'pace_s_per_mi' },
  { key: 'avg_hr', label: 'Avg HR', unit: 'bpm', betterWhen: 'lower', neutralBand: 1, group: 'performance', format: 'int' },
  { key: 'elevation_gain_ft', label: 'Elevation gain', unit: 'ft', betterWhen: 'none', neutralBand: null, group: 'performance', format: 'int' },

  // Running form
  { key: 'avg_cadence', label: 'Cadence', unit: 'spm', betterWhen: 'higher', neutralBand: 1, group: 'running_form', format: 'int' },
  { key: 'avg_stride_length', label: 'Stride', unit: 'cm', betterWhen: 'higher', neutralBand: 1, group: 'running_form', format: 'int' },
  { key: 'avg_gct', label: 'GCT', unit: 'ms', betterWhen: 'lower', neutralBand: 3, group: 'running_form', format: 'int' },
  { key: 'avg_vert_osc', label: 'Vert osc', unit: 'cm', betterWhen: 'lower', neutralBand: 0.3, group: 'running_form', format: 'dec1' },
  { key: 'avg_vert_ratio', label: 'Vert ratio', unit: '%', betterWhen: 'lower', neutralBand: 0.3, group: 'running_form', format: 'dec1' },

  // Conditions
  { key: 'avg_temp', label: 'Temp', unit: '°F', betterWhen: 'lower', neutralBand: 2, group: 'conditions', format: 'dec1' },
  { key: 'altitude_acclimation_m', label: 'Altitude acclimation', unit: 'm', betterWhen: 'none', neutralBand: null, group: 'conditions', format: 'int' },

  // Fitness and body
  { key: 'vo2_max_value', label: 'VO2 max', unit: '', betterWhen: 'higher', neutralBand: 0.2, group: 'fitness_body', format: 'dec1' },
  { key: 'resting_hr_asleep', label: 'Resting HR', unit: 'bpm', betterWhen: 'lower', neutralBand: 1, group: 'fitness_body', format: 'int' },
  { key: 'weight_lb', label: 'Weight', unit: 'lb', betterWhen: 'lower', neutralBand: 0.5, group: 'fitness_body', format: 'dec1' },
  { key: 'fat_pct', label: 'Fat', unit: '%', betterWhen: 'lower', neutralBand: 0.5, group: 'fitness_body', format: 'dec1' },
  { key: 'muscle_pct', label: 'Muscle', unit: '%', betterWhen: 'higher', neutralBand: 0.5, group: 'fitness_body', format: 'dec1' },

  // Load and recovery
  { key: 'training_load_acute', label: 'Acute load', unit: '', betterWhen: 'lower', neutralBand: 2, group: 'load_recovery', format: 'int' },
  { key: 'training_load_pct', label: 'Load', unit: '%', betterWhen: 'lower', neutralBand: 2, group: 'load_recovery', format: 'int' },
  { key: 'sleep_hours', label: 'Sleep', unit: '', betterWhen: 'higher', neutralBand: 0.1, group: 'load_recovery', format: 'hours_hm' },
  { key: 'sleep_score', label: 'Sleep score', unit: '', betterWhen: 'higher', neutralBand: 2, group: 'load_recovery', format: 'int' },
  { key: 'awake_hours', label: 'Awake', unit: '', betterWhen: 'none', neutralBand: null, group: 'load_recovery', format: 'hours_hm' },

  // Nutrition (pre-activity lookback totals from food.diary_entries)
  { key: 'caffeine_2h_mg', label: 'Caffeine last 2 h', unit: 'mg', betterWhen: 'none', neutralBand: null, group: 'nutrition', format: 'int' },
  { key: 'kcal_2h', label: 'Calories last 2 h', unit: 'kcal', betterWhen: 'none', neutralBand: null, group: 'nutrition', format: 'int' },
  { key: 'kcal_12h', label: 'Calories last 12 h', unit: 'kcal', betterWhen: 'none', neutralBand: null, group: 'nutrition', format: 'int' },
];

const GROUP_LABELS: ReadonlyArray<{ key: MetricGroupKey; label: string }> = [
  { key: 'performance', label: 'Performance' },
  { key: 'running_form', label: 'Running form' },
  { key: 'conditions', label: 'Conditions' },
  { key: 'fitness_body', label: 'Fitness and body' },
  { key: 'load_recovery', label: 'Load and recovery' },
  { key: 'nutrition', label: 'Nutrition' },
];

/** Catalog grouped into the 6 All Metrics tables. */
export const METRIC_GROUPS: ReadonlyArray<MetricGroupDefinition> = GROUP_LABELS.map((g) => ({
  key: g.key,
  label: g.label,
  metrics: METRIC_CATALOG.filter((m) => m.group === g.key),
}));

/** Lookup a metric definition by snapshot key. */
export function getMetricDefinition(key: MetricKey): MetricDefinition | undefined {
  return METRIC_CATALOG.find((m) => m.key === key);
}

/** Read a numeric field from an activity metric snapshot, or null if absent. */
export function readSnapshotNumber(
  snapshot: ActivityMetricSnapshot | null | undefined,
  key: MetricKey,
): number | null {
  if (!snapshot) return null;
  const raw = snapshot[key];
  return typeof raw === 'number' && Number.isFinite(raw) ? raw : null;
}

/** Format a duration in seconds as `m:ss`, `h:mm:ss`, or with tenths. */
export function formatDurationMSS(
  seconds: number | null | undefined,
  opts: { showTenths?: boolean; forceSign?: boolean } = {},
): string {
  if (typeof seconds !== 'number' || !Number.isFinite(seconds)) return MISSING_VALUE;
  const abs = Math.abs(seconds);
  const prefix = seconds < 0 ? MINUS_SIGN : opts.forceSign && seconds > 0 ? '+' : '';

  if (opts.showTenths) {
    const tenthsTotal = Math.round(abs * 10);
    const tenths = tenthsTotal % 10;
    const wholeTotal = Math.floor(tenthsTotal / 10);
    const secs = wholeTotal % 60;
    const mins = Math.floor(wholeTotal / 60);
    if (mins >= 60) {
      const hrs = Math.floor(mins / 60);
      const remMins = mins % 60;
      return `${prefix}${hrs}:${String(remMins).padStart(2, '0')}:${String(secs).padStart(2, '0')}.${tenths}`;
    }
    return `${prefix}${mins}:${String(secs).padStart(2, '0')}.${tenths}`;
  }

  const whole = Math.round(abs);
  const secs = whole % 60;
  const mins = Math.floor(whole / 60);
  if (mins >= 60) {
    const hrs = Math.floor(mins / 60);
    const remMins = mins % 60;
    return `${prefix}${hrs}:${String(remMins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
  }
  return `${prefix}${mins}:${String(secs).padStart(2, '0')}`;
}

/** Format a duration in decimal hours as `h:mm` (with optional sign). */
export function formatHoursHM(
  hours: number | null | undefined,
  opts: { forceSign?: boolean } = {},
): string {
  if (typeof hours !== 'number' || !Number.isFinite(hours)) return MISSING_VALUE;
  const totalMinutes = Math.round(Math.abs(hours) * 60);
  if (totalMinutes === 0 && opts.forceSign) return '0';
  const hrs = Math.floor(totalMinutes / 60);
  const mins = totalMinutes % 60;
  const prefix = hours < 0 ? MINUS_SIGN : opts.forceSign && hours > 0 ? '+' : '';
  return `${prefix}${hrs}:${String(mins).padStart(2, '0')}`;
}

/** Format a metric value with its native unit, returning "–" or "n/a" when missing. */
export function formatMetricValue(
  def: MetricDefinition,
  value: number | null | undefined,
  opts: { unrecorded?: boolean; includeUnit?: boolean } = {},
): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return opts.unrecorded ? UNRECORDED_VALUE : MISSING_VALUE;
  }

  const includeUnit = opts.includeUnit ?? true;
  let core: string;
  switch (def.format) {
    case 'duration_s':
      core = formatDurationMSS(value, { showTenths: false });
      break;
    case 'pace_s_per_mi':
      core = formatDurationMSS(value, { showTenths: false });
      break;
    case 'hours_hm':
      core = formatHoursHM(value, { forceSign: false });
      break;
    case 'int':
      core = String(Math.round(value));
      break;
    case 'dec1':
      core = value.toFixed(1);
      break;
    case 'dec2':
      core = value.toFixed(2);
      break;
  }

  if (core.startsWith('-')) {
    core = `${MINUS_SIGN}${core.slice(1)}`;
  }

  if (!includeUnit || !def.unit) return core;
  if (def.unit === '%' || def.unit === '°F' || def.unit === '/mi') {
    return `${core}${def.unit}`;
  }
  return `${core} ${def.unit}`;
}

/** Format a signed delta (`this run − baseline`) using a true minus sign. */
export function formatSignedDelta(
  def: MetricDefinition,
  delta: number | null | undefined,
): string {
  if (typeof delta !== 'number' || !Number.isFinite(delta)) return MISSING_VALUE;
  if (Math.abs(delta) < 1e-9) return '0';

  if (def.format === 'duration_s' || def.format === 'pace_s_per_mi') {
    return formatDurationMSS(delta, { showTenths: false, forceSign: true });
  }

  if (def.format === 'hours_hm') {
    return formatHoursHM(delta, { forceSign: true });
  }

  const prefix = delta < 0 ? MINUS_SIGN : '+';
  const abs = Math.abs(delta);
  switch (def.format) {
    case 'int': {
      const rounded = Math.round(abs);
      if (rounded === 0) return '0';
      return `${prefix}${rounded}`;
    }
    case 'dec1': {
      const text = abs.toFixed(1);
      if (Number(text) === 0) return '0';
      return `${prefix}${text}`;
    }
    case 'dec2': {
      const text = abs.toFixed(2);
      if (Number(text) === 0) return '0';
      return `${prefix}${text}`;
    }
  }
}

/** Classify whether a delta (`this run − baseline`) is better, worse, or neutral. */
export function classifyDeltaDirection(
  def: MetricDefinition,
  delta: number | null | undefined,
): DeltaDirection {
  if (typeof delta !== 'number' || !Number.isFinite(delta)) return 'neutral';
  if (def.betterWhen === 'none') return 'neutral';
  if (def.neutralBand != null && Math.abs(delta) <= def.neutralBand) return 'neutral';
  if (delta === 0) return 'neutral';
  if (def.betterWhen === 'lower') {
    return delta < 0 ? 'better' : 'worse';
  }
  return delta > 0 ? 'better' : 'worse';
}

/** Map a delta direction to the screen palette color. */
export function deltaColor(direction: DeltaDirection): string {
  return DIRECTION_COLORS[direction];
}

/** Compute `this run − baseline`, format it with true minus, and assign direction color. */
export function formatDeltaWithDirection(
  def: MetricDefinition,
  current: number | null | undefined,
  baseline: number | null | undefined,
): FormattedDelta {
  if (
    typeof current !== 'number' ||
    !Number.isFinite(current) ||
    typeof baseline !== 'number' ||
    !Number.isFinite(baseline)
  ) {
    return {
      delta: null,
      text: MISSING_VALUE,
      direction: 'neutral',
      color: DIRECTION_COLORS.noData,
    };
  }
  const delta = current - baseline;
  const direction = classifyDeltaDirection(def, delta);
  return {
    delta,
    text: formatSignedDelta(def, delta),
    direction,
    color: deltaColor(direction),
  };
}

/** Compute Efficiency Factor (meters per minute ÷ average HR) from pace (s/mi) and avg HR. */
export function computeEfficiencyFactor(
  snapshot: ActivityMetricSnapshot | null | undefined,
): number | null {
  if (!snapshot) return null;
  const pace = snapshot.pace_s_per_mi;
  const avgHr = snapshot.avg_hr;
  if (
    typeof pace !== 'number' ||
    !Number.isFinite(pace) ||
    pace <= 0 ||
    typeof avgHr !== 'number' ||
    !Number.isFinite(avgHr) ||
    avgHr <= 0
  ) {
    return null;
  }
  const metersPerMin = (METERS_PER_MILE / pace) * 60;
  return metersPerMin / avgHr;
}

/**
 * Compute Speed %, raw Efficiency Factors (EF), Efficiency %, and a one-line
 * summary sentence comparing `current` against `baseline`.
 */
export function computeDerivedComparison(
  current: ActivityMetricSnapshot,
  baseline: ActivityMetricSnapshot | null,
): DerivedComparisonResult {
  const efCurrent = computeEfficiencyFactor(current);

  if (!baseline) {
    return {
      speedPct: null,
      efCurrent,
      efBaseline: null,
      efficiencyPct: null,
      summarySentence: 'First attempt on this course — no baseline comparison yet.',
    };
  }

  let speedPct: number | null = null;
  const curPace = current.pace_s_per_mi;
  const basePace = baseline.pace_s_per_mi;
  if (
    typeof curPace === 'number' &&
    Number.isFinite(curPace) &&
    curPace > 0 &&
    typeof basePace === 'number' &&
    Number.isFinite(basePace) &&
    basePace > 0
  ) {
    speedPct = (basePace / curPace) * 100;
  } else if (
    typeof current.elapsed_duration_s === 'number' &&
    Number.isFinite(current.elapsed_duration_s) &&
    current.elapsed_duration_s > 0 &&
    typeof baseline.elapsed_duration_s === 'number' &&
    Number.isFinite(baseline.elapsed_duration_s) &&
    baseline.elapsed_duration_s > 0
  ) {
    speedPct = (baseline.elapsed_duration_s / current.elapsed_duration_s) * 100;
  }

  const efBaseline = computeEfficiencyFactor(baseline);
  const efficiencyPct =
    efCurrent != null && efBaseline != null && efBaseline > 0
      ? (efCurrent / efBaseline) * 100
      : null;

  const parts: string[] = [];

  if (
    typeof current.vo2_max_value === 'number' &&
    typeof baseline.vo2_max_value === 'number'
  ) {
    const vo2Delta = current.vo2_max_value - baseline.vo2_max_value;
    if (vo2Delta > 0.2) parts.push('Fitness is up');
    else if (vo2Delta < -0.2) parts.push('Fitness is down');
    else parts.push('Fitness is steady');
  } else {
    parts.push('Compared to baseline');
  }

  if (speedPct != null) {
    const diff = Math.round(speedPct - 100);
    if (diff === 0) parts.push('speed matches baseline');
    else if (diff > 0) parts.push(`speed ${diff}% faster`);
    else parts.push(`speed ${Math.abs(diff)}% slower`);
  }

  if (efficiencyPct != null) {
    const diff = Math.round(efficiencyPct - 100);
    if (diff === 0) parts.push('efficiency matches baseline');
    else if (diff > 0) parts.push(`efficiency ${diff}% higher`);
    else parts.push(`efficiency ${Math.abs(diff)}% lower`);
  }

  const summarySentence =
    parts.length > 0 ? `${parts[0]}; ${parts.slice(1).join(', ')}.`.replace('; .', '.') : '';

  return {
    speedPct,
    efCurrent,
    efBaseline,
    efficiencyPct,
    summarySentence,
  };
}

function median(values: ReadonlyArray<number>): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if (sorted.length % 2 === 1) return sorted[mid];
  return (sorted[mid - 1] + sorted[mid]) / 2;
}

function computeMad(values: ReadonlyArray<number>): number | null {
  const med = median(values);
  if (med == null) return null;
  const deviations = values.map((v) => Math.abs(v - med));
  const mad = median(deviations);
  return mad == null ? null : mad;
}

interface ScorecardSpec {
  key: string;
  label: string;
  unit: string;
  betterWhen: BetterWhen;
  neutralBand: number;
  format: MetricValueFormat;
  read: (snap: ActivityMetricSnapshot) => number | null;
}

const SCORECARD_SPECS: ReadonlyArray<ScorecardSpec> = [
  {
    key: 'pace_s_per_mi',
    label: 'Pace',
    unit: '/mi',
    betterWhen: 'lower',
    neutralBand: 3,
    format: 'pace_s_per_mi',
    read: (s) => readSnapshotNumber(s, 'pace_s_per_mi'),
  },
  {
    key: 'efficiency_factor',
    label: 'Efficiency',
    unit: 'EF',
    betterWhen: 'higher',
    neutralBand: 0.01,
    format: 'dec2',
    read: (s) => computeEfficiencyFactor(s),
  },
  {
    key: 'avg_hr',
    label: 'Avg HR',
    unit: 'bpm',
    betterWhen: 'lower',
    neutralBand: 1,
    format: 'int',
    read: (s) => readSnapshotNumber(s, 'avg_hr'),
  },
  {
    key: 'avg_cadence',
    label: 'Cadence',
    unit: 'spm',
    betterWhen: 'higher',
    neutralBand: 1,
    format: 'int',
    read: (s) => readSnapshotNumber(s, 'avg_cadence'),
  },
  {
    key: 'avg_stride_length',
    label: 'Stride',
    unit: 'cm',
    betterWhen: 'higher',
    neutralBand: 1,
    format: 'int',
    read: (s) => readSnapshotNumber(s, 'avg_stride_length'),
  },
  {
    key: 'avg_gct',
    label: 'GCT',
    unit: 'ms',
    betterWhen: 'lower',
    neutralBand: 3,
    format: 'int',
    read: (s) => readSnapshotNumber(s, 'avg_gct'),
  },
  {
    key: 'weight_lb',
    label: 'Weight',
    unit: 'lb',
    betterWhen: 'lower',
    neutralBand: 0.5,
    format: 'dec1',
    read: (s) => readSnapshotNumber(s, 'weight_lb'),
  },
];

function formatPctLabel(pct: number | null): string {
  if (pct == null || !Number.isFinite(pct)) return MISSING_VALUE;
  const rounded = Math.round(pct);
  if (rounded === 0) return '0%';
  return `${rounded < 0 ? MINUS_SIGN : '+'}${Math.abs(rounded)}%`;
}

/**
 * Build normalized diverging bar specs for the Scorecard card.
 *
 * With ≥ 8 comparable historical runs (excluding current), normalizes each row by
 * `s = max(1.4826 * MAD, neutralBand)` with a symmetric cap clamped to `[2, 5]`.
 * With < 8 comparable runs, falls back to percent change with a cap clamped to `[5, 25]`.
 */
export function buildScorecardRows(
  current: ActivityMetricSnapshot,
  baseline: ActivityMetricSnapshot,
  history: ReadonlyArray<ActivityMetricSnapshot>,
): ScorecardResult {
  const comparable = history
    .filter((item) => current.activity_id == null || item.activity_id !== current.activity_id)
    .slice(0, MAX_COMPARABLE_HISTORY);

  const useMad = comparable.length >= MIN_COMPARABLE_RUNS;
  const mode: 'mad' | 'pct' = useMad ? 'mad' : 'pct';

  const rawRows = SCORECARD_SPECS.map((spec) => {
    const curVal = spec.read(current);
    const baseVal = spec.read(baseline);
    const delta =
      curVal != null && baseVal != null ? curVal - baseVal : null;
    const pctChange =
      delta != null && baseVal != null && Math.abs(baseVal) > 1e-9
        ? (delta / baseVal) * 100
        : null;

    let normalized: number | null = null;
    if (delta != null) {
      if (useMad) {
        const series = comparable
          .map((snap) => spec.read(snap))
          .filter((v): v is number => typeof v === 'number' && Number.isFinite(v));
        const mad = series.length >= MIN_COMPARABLE_RUNS ? computeMad(series) : null;
        const scale = Math.max(mad != null ? MAD_SCALE * mad : 0, spec.neutralBand);
        normalized = scale > 0 ? delta / scale : null;
      } else {
        normalized = pctChange;
      }
    }

    const tempDef: MetricDefinition = {
      key: 'avg_hr',
      label: spec.label,
      unit: spec.unit,
      betterWhen: spec.betterWhen,
      neutralBand: spec.neutralBand,
      group: 'performance',
      format: spec.format,
    };

    const direction = classifyDeltaDirection(tempDef, delta);
    const isNeutral = direction === 'neutral';
    const deltaLabel = formatSignedDelta(tempDef, delta);
    const pctLabel = formatPctLabel(pctChange);
    const nativeLabel =
      delta == null
        ? MISSING_VALUE
        : pctChange == null
          ? deltaLabel
          : `${deltaLabel} · ${pctLabel}`;

    return {
      spec,
      curVal,
      baseVal,
      delta,
      pctChange,
      normalized,
      direction,
      isNeutral,
      deltaLabel,
      pctLabel,
      nativeLabel,
    };
  });

  const cap = useMad
    ? divergingCap(
        rawRows.map((r) => r.normalized),
        { minCap: 2, maxCap: 5 },
      )
    : divergingCap(
        rawRows.map((r) => r.normalized),
        { minCap: 5, maxCap: 25 },
      );

  const ticks: number[] = [];
  if (useMad) {
    const intCap = Math.max(1, Math.round(cap));
    for (let t = -intCap; t <= intCap; t += 1) {
      ticks.push(t);
    }
  } else {
    ticks.push(-cap, 0, cap);
  }

  const rows: ScorecardRow[] = rawRows.map((r) => {
    const raw = r.normalized;
    let clampedValue = 0;
    let overflow: 'neg' | 'pos' | null = null;
    if (raw != null && Number.isFinite(raw)) {
      if (raw > cap) {
        clampedValue = cap;
        overflow = 'pos';
      } else if (raw < -cap) {
        clampedValue = -cap;
        overflow = 'neg';
      } else {
        clampedValue = raw;
      }
    }

    return {
      key: r.spec.key,
      label: r.spec.label,
      unit: r.spec.unit,
      current: r.curVal,
      baseline: r.baseVal,
      delta: r.delta,
      pctChange: r.pctChange,
      normalized: r.normalized,
      clampedValue,
      overflow,
      direction: r.direction,
      color: deltaColor(r.direction),
      isNeutral: r.isNeutral,
      deltaLabel: r.deltaLabel,
      pctLabel: r.pctLabel,
      nativeLabel: r.nativeLabel,
    };
  });

  return { mode, cap, ticks, rows };
}
