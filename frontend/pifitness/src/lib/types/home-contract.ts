/**
 * Home Module Contract (010-006 T01).
 *
 * Cross-surface contract for the home screen quick-add buttons:
 *   - "Log coffee (12 fl oz)" -> food_id 2
 *   - "Log Joy Juice (1 serving)" -> food_id 52
 *
 * Each button POSTs a diary entry for today via the existing log entry path.
 * The backend consumes `QuickLogRequest` and returns a `DayEntry` (the
 * snapshot entry just created), reusing the food contract types so there is
 * exactly one place a diary log request/response is defined.
 *
 * Per OQ-1 (reviewed), the food_id is hard-coded per button; no name-resolution
 * endpoint is needed for two known items.
 */

import type { ComponentType } from 'react';
import type { DayEntry, LogEntryRequest } from './food-contract';

/** Request body the home page sends to log a quick-add food today. */
export interface QuickLogRequest {
  food_id: number;
  qty: number;
  unit: string;
}

/** Response returned after a quick-log: the snapshot entry just created. */
export type QuickLogResponse = DayEntry;

/** Hard-coded quick-add button definitions resolved at review time (OQ-1). */
export const QUICK_LOG_BUTTONS: {
  readonly id: string;
  readonly label: string;
  readonly food_id: number;
  readonly qty: number;
  readonly unit: string;
}[] = [
  { id: 'log-coffee', label: 'Coffee', food_id: 2, qty: 12, unit: 'fl oz' },
  { id: 'log-joy-juice', label: 'Smoothie', food_id: 52, qty: 1, unit: 'serving' },
];

/** Build a `LogEntryRequest` for posting to POST /api/food/diary. */
export function toLogEntryRequest(
  button: (typeof QUICK_LOG_BUTTONS)[number]
): LogEntryRequest {
  return {
    food_id: button.food_id,
    qty: button.qty,
    unit: button.unit,
    logged_at: undefined,
  };
}

/** Single row from `logging.health_checks` (latest per check_name). */
export interface HealthCheckRow {
  check_id: number;
  check_time_utc: string;
  check_name: string;
  status: 'ok' | 'warn' | 'critical' | string;
  value: number | string | null;
  message: string | null;
}

/** Response from `GET /api/admin/health-checks`. */
export interface HealthChecksResponse {
  overall: 'ok' | 'warn' | 'critical' | 'unknown';
  passing_count: number;
  total_count: number;
  checks: HealthCheckRow[];
}

/** Single 15-minute point in the rolling 24-hour calorie balance series. */
export interface CalorieDeficitPoint {
  ts_utc: string;
  balance_kcal: number;
}

/** Food or activity event marker inside the rolling 24-hour window. */
export interface CalorieDeficitEvent {
  ts_utc: string;
  type: 'food' | 'activity';
  label: string;
  kcal: number;
}

/** Response from `GET /api/health/calorie-deficit`. */
export interface CalorieDeficitResponse {
  current_deficit_kcal: number | null;
  base_rate_kcal_per_day: number | null;
  base_rate_source: 'adaptive' | 'body_comp_fallback' | 'unavailable';
  series: CalorieDeficitPoint[];
  events: CalorieDeficitEvent[];
}

/** Descriptor for a modular home screen tile in the registry. */
export interface HomeTileDefinition {
  id: string;
  order: number;
  span?: 'compact' | 'full';
  visibleWhen?: (now: Date) => boolean;
  Component: ComponentType;
}

/** Single timestamped weight point in pounds. */
export interface WeightPoint {
  ts_utc: string;
  weight_lb: number;
}

/** Step-function weight target period starting at start_ts_utc. */
export interface WeightTargetPeriod {
  start_ts_utc: string;
  end_ts_utc: string | null;
  weight_lb: number;
  target_date: string | null;
}

/** Response from `GET /api/health/weight-summary`. */
export interface WeightSummaryResponse {
  latest_weight_lb: number | null;
  latest_ts_utc: string | null;
  delta_7d_lb: number | null;
  streak_days: number;
  sparkline_7d: WeightPoint[];
  history_30d: WeightPoint[];
  target_periods: WeightTargetPeriod[];
  projection: WeightPoint[];
  y_axis_bounds: { min_lb: number; max_lb: number } | null;
}

/** Request payload for `POST /api/health/dimensions` (values in centimeters). */
export interface BodyDimensionsRequest {
  butt_cm: number;
  waist_cm: number;
  stomach_cm: number;
  chest_cm: number;
}

/** Request payload for `POST /api/health/weight-targets`. */
export interface WeightTargetRequest {
  weight_lb: number;
  target_date?: string | null;
}

/** Request payload for `POST /api/health/training-cycles`. */
export interface TrainingCycleRequest {
  cycle_start_date: string;
  cycle_name?: string | null;
}

/** Response from `POST /api/health/photos`. */
export interface PhotoUploadResponse {
  photo_type: 'front' | 'side';
  file_name: string;
  captured_at_utc: string;
  metadata_json: Record<string, unknown>;
}
