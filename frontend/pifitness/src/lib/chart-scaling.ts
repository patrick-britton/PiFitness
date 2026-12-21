/**
 * Pure chart-scaling utilities (no React, no DOM).
 *
 * Implements Heckbert nice-number ticks, outward-rounded data-fit domains,
 * robust percentile ranges, diverging axis caps, and Tukey outlier fences
 * with guards for empty, single-point, identical, null, and outlier inputs.
 */

export interface NiceDomainOptions {
  /** Fractional padding applied to each side of the data span (default 0.05). */
  pad?: number;
  /** Minimum total span so small variance does not explode visually. */
  minSpan?: number;
  /** Values that must always lie inside the returned domain (e.g. baseline, refs). */
  include?: ReadonlyArray<number | null | undefined>;
  /** Force the lower bound to 0 when scaling magnitude/ratio charts. */
  zeroBaseline?: boolean;
}

export interface DivergingCapOptions {
  /** Minimum symmetric axis cap (default 2). */
  minCap?: number;
  /** Maximum symmetric axis cap (default 5). */
  maxCap?: number;
}

function finiteValues(values: ReadonlyArray<number | null | undefined>): number[] {
  const out: number[] = [];
  for (let i = 0; i < values.length; i += 1) {
    const v = values[i];
    if (typeof v === 'number' && Number.isFinite(v)) {
      out.push(v);
    }
  }
  return out;
}

function roundFloat(value: number, step: number): number {
  if (!Number.isFinite(value)) return 0;
  if (!Number.isFinite(step) || step === 0) return value;
  const decimals = Math.max(0, -Math.floor(Math.log10(Math.abs(step))) + 2);
  const factor = 10 ** Math.min(decimals, 10);
  const rounded = Math.round(value * factor) / factor;
  return Object.is(rounded, -0) ? 0 : rounded;
}

/**
 * Return a "nice" number approximately equal to `value`, from {1, 2, 2.5, 5} × 10^k.
 * When `round` is true (default), rounds to the nearest nice value; otherwise rounds up.
 */
export function niceNum(value: number, round = true): number {
  if (!Number.isFinite(value) || value === 0) return 0;
  const abs = Math.abs(value);
  const sign = value < 0 ? -1 : 1;
  const exponent = Math.floor(Math.log10(abs));
  const fraction = abs / 10 ** exponent;

  let niceFraction: number;
  if (round) {
    if (fraction < 1.5) niceFraction = 1;
    else if (fraction < 2.25) niceFraction = 2;
    else if (fraction < 3.5) niceFraction = 2.5;
    else if (fraction < 7.5) niceFraction = 5;
    else niceFraction = 10;
  } else {
    if (fraction <= 1) niceFraction = 1;
    else if (fraction <= 2) niceFraction = 2;
    else if (fraction <= 2.5) niceFraction = 2.5;
    else if (fraction <= 5) niceFraction = 5;
    else niceFraction = 10;
  }

  return sign * niceFraction * 10 ** exponent;
}

/**
 * Compute evenly spaced nice tick values spanning `domain`.
 * Handles reversed, identical, or non-finite domains safely.
 */
export function niceTicks(domain: [number, number], targetCount = 5): number[] {
  const [rawLo, rawHi] = domain;
  if (!Number.isFinite(rawLo) || !Number.isFinite(rawHi)) return [];

  const lo = Math.min(rawLo, rawHi);
  const hi = Math.max(rawLo, rawHi);
  const span = hi - lo;

  if (span === 0) return [roundFloat(lo, Math.abs(lo) || 1)];

  const safeTarget = Math.max(2, Math.round(targetCount));
  const step = niceNum(span / Math.max(1, safeTarget - 1), true);
  if (step <= 0 || !Number.isFinite(step)) {
    return [roundFloat(lo, span), roundFloat(hi, span)];
  }

  const start = Math.ceil((lo - step * 1e-9) / step) * step;
  const end = Math.floor((hi + step * 1e-9) / step) * step;

  const ticks: number[] = [];
  const maxIterations = Math.max(safeTarget * 4, 24);
  for (let i = 0; i < maxIterations; i += 1) {
    const val = start + i * step;
    if (val > end + step * 1e-9) break;
    ticks.push(roundFloat(val, step));
  }

  if (ticks.length === 0) {
    return [roundFloat(lo, step), roundFloat(hi, step)];
  }
  return ticks;
}

/**
 * Compute an outward-rounded domain covering all finite `values` (and `opts.include`).
 * Falls back to `[0, minSpan || 1]` when no finite values are provided.
 */
export function niceDomain(
  values: ReadonlyArray<number | null | undefined>,
  opts: NiceDomainOptions = {},
): [number, number] {
  const pad = opts.pad ?? 0.05;
  const minSpan = opts.minSpan && opts.minSpan > 0 ? opts.minSpan : 1;
  const zeroBaseline = opts.zeroBaseline ?? false;

  const combined = finiteValues(values);
  if (opts.include) {
    combined.push(...finiteValues(opts.include));
  }

  if (combined.length === 0) {
    return [0, minSpan];
  }

  let lo = Math.min(...combined);
  let hi = Math.max(...combined);

  if (zeroBaseline) {
    lo = Math.min(0, lo);
    hi = Math.max(0, hi);
  }

  let span = hi - lo;
  if (span === 0) {
    if (zeroBaseline) {
      hi = lo + minSpan;
    } else {
      const half = minSpan / 2;
      lo -= half;
      hi += half;
    }
    span = hi - lo;
  } else {
    const padAmt = span * Math.max(0, pad);
    if (!zeroBaseline || lo < 0) {
      lo -= padAmt;
    }
    hi += padAmt;
    if (hi - lo < minSpan) {
      const extra = (minSpan - (hi - lo)) / 2;
      if (zeroBaseline && lo >= 0) {
        hi = lo + minSpan;
      } else {
        lo -= extra;
        hi += extra;
      }
    }
    span = hi - lo;
  }

  const step = niceNum(span / 4, true);
  if (step <= 0 || !Number.isFinite(step)) {
    return [lo, hi];
  }

  const niceLo = zeroBaseline && lo >= 0 ? 0 : Math.floor(lo / step) * step;
  const niceHi = Math.ceil(hi / step) * step;

  if (niceHi <= niceLo) {
    return [niceLo, niceLo + step];
  }

  return [roundFloat(niceLo, step), roundFloat(niceHi, step)];
}

function percentile(sorted: ReadonlyArray<number>, pct: number): number {
  if (sorted.length === 0) return NaN;
  if (sorted.length === 1) return sorted[0];
  const clamped = Math.max(0, Math.min(100, pct));
  const index = (clamped / 100) * (sorted.length - 1);
  const loIdx = Math.floor(index);
  const hiIdx = Math.ceil(index);
  if (loIdx === hiIdx) return sorted[loIdx];
  const weight = index - loIdx;
  return sorted[loIdx] * (1 - weight) + sorted[hiIdx] * weight;
}

/**
 * Compute a percentile-trimmed range `[lo, hi]` over finite values.
 * Defaults to the 2nd and 99.5th percentiles (matching the HR chart scaling rule).
 */
export function robustRange(
  values: ReadonlyArray<number | null | undefined>,
  loPct = 2,
  hiPct = 99.5,
): [number, number] | null {
  const nums = finiteValues(values);
  if (nums.length === 0) return null;
  nums.sort((a, b) => a - b);
  const lo = percentile(nums, Math.min(loPct, hiPct));
  const hi = percentile(nums, Math.max(loPct, hiPct));
  return [lo, hi];
}

/**
 * Compute a symmetric diverging axis cap rounded up to a nice value,
 * clamped to `[minCap, maxCap]` (defaults: 2 to 5).
 */
export function divergingCap(
  absValues: ReadonlyArray<number | null | undefined>,
  opts: DivergingCapOptions = {},
): number {
  const minCap = opts.minCap ?? 2;
  const maxCap = opts.maxCap ?? 5;
  const nums = finiteValues(absValues).map((v) => Math.abs(v));

  if (nums.length === 0) return minCap;
  const maxAbs = Math.max(...nums);
  if (maxAbs <= 0) return minCap;

  const rounded = niceNum(maxAbs, false);
  const clamped = Math.max(minCap, Math.min(maxCap, rounded));
  return roundFloat(clamped, clamped || 1);
}

/**
 * Compute Tukey outlier fences `[Q1 - k * IQR, Q3 + k * IQR]` (default `k = 1.5`).
 * Returns `null` for empty input, or `[min, max]` when fewer than 4 finite points exist.
 */
export function tukeyFences(
  values: ReadonlyArray<number | null | undefined>,
  k = 1.5,
): [number, number] | null {
  const nums = finiteValues(values);
  if (nums.length === 0) return null;
  nums.sort((a, b) => a - b);
  if (nums.length < 4) {
    return [nums[0], nums[nums.length - 1]];
  }
  const q1 = percentile(nums, 25);
  const q3 = percentile(nums, 75);
  const iqr = q3 - q1;
  const factor = Number.isFinite(k) && k >= 0 ? k : 1.5;
  return [q1 - factor * iqr, q3 + factor * iqr];
}

const NICE_DURATION_STEPS_S: ReadonlyArray<number> = [
  1, 2, 5, 10, 15, 20, 30,
  60, 120, 180, 300, 600, 900, 1200, 1800,
  3600,
];

/**
 * Pick a clock-friendly histogram bucket width (in seconds) so `spanSeconds`
 * divides into roughly `targetBars` readable bins.
 * Uses fixed nice intervals (1s..30s, 1m..30m, 1h+) for stability and easy scanning.
 */
export function niceDurationBucketSize(
  spanSeconds: number,
  targetBars = 14,
): number {
  if (!Number.isFinite(spanSeconds) || spanSeconds <= 0) return 60;
  // Keep 1-minute buckets for typical course spreads up to ~45 min (e.g. Tink's Sad Balloon ~36m).
  // Above 45 min, step up to 2-minute buckets (or larger nice steps).
  if (spanSeconds > 60 && spanSeconds <= 45 * 60) {
    const subMinuteRaw = spanSeconds / Math.max(4, Math.round(targetBars));
    if (subMinuteRaw > 30) return 60;
  }
  const safeTarget = Math.max(4, Math.round(targetBars));
  const rawStep = spanSeconds / safeTarget;

  for (const step of NICE_DURATION_STEPS_S) {
    if (step >= rawStep) return step;
  }
  const hours = Math.ceil(rawStep / 3600);
  return Math.max(1, hours) * 3600;
}

/**
 * Human-readable label for a duration bucket width (e.g. `15s`, `1-min`, `2-min`, `1-hr`).
 */
export function formatBucketSizeLabel(bucketSeconds: number): string {
  if (!Number.isFinite(bucketSeconds) || bucketSeconds <= 0) return '1-min';
  if (bucketSeconds < 60) return `${Math.round(bucketSeconds)}s`;
  if (bucketSeconds < 3600 && bucketSeconds % 60 === 0) {
    return `${bucketSeconds / 60}-min`;
  }
  if (bucketSeconds % 3600 === 0) {
    return `${bucketSeconds / 3600}-hr`;
  }
  return `${Math.round(bucketSeconds)}s`;
}
