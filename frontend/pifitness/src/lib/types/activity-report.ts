/**
 * Activity Report Types
 *
 * Cross-surface data contract for the Recent Activity Report feature (009-001,
 * reworked by 004-006). Shared between the frontend (React) and backend
 * (FastAPI Pydantic models in backend/schemas/activity_schemas.py).
 *
 * GET /api/activities/report?activity_id=<id>?
 * Optional id; default = newest qualifying activity (run / trail run / walk /
 * hike, >1000 m, non-null activity_path — 004-006 resolved OQ-1 B).
 */

/** Metrics displayed in the report's summary header for a single activity. */
export interface ActivityReportHeader {
  /** UTC start timestamp (ISO 8601); the UI renders it in local time. */
  start_utc: string;
  /** Activity distance in miles. */
  distance_mi: number;
  /** Formatted distance from vw_activity_header_stats (e.g. '4.6 mi'). */
  distance_display: string;
  /** Total elevation gain in meters (from activities.activities). */
  elevation_m_gain: number | null;
  /** Total duration in seconds (per OQ-4: activity_time_s from vw_activity_summary). */
  total_time_s: number;
  /** Formatted total time as h:mm:ss.ms. */
  total_time_text: string;
  /** Duration display from vw_activity_header_stats (e.g. '46:45.7'). */
  total_time_display: string;
  /** Formatted pace as m:ss.ms/mi. */
  pace_text: string;
  /** Pace display from vw_activity_header_stats (e.g. '10:09.9/mi'). */
  pace_display: string;
  /** Median heart rate, when available. */
  hr_median: number | null;
  /** Maximum heart rate, when available. */
  hr_max: number | null;
  /** Activity name from activities.activities (title fallback when not a course). */
  activity_name: string | null;
  /** Raw activity type name (e.g. 'running', 'trail_running', 'hiking', 'walking'). */
  activity_type_name: string;
  /** Total activity distance in METERS (exact; x-axis max for the HR/elevation charts). */
  distance_m: number;
}

/** A course or crossed segment with its comparison against prior/best efforts. */
export interface ActivityReportSegment {
  /** Segment identifier. */
  segment_id: number;
  /** Segment (or course) name. */
  name: string;
  /** True when this row is the course (is_course = true in the leaderboard view). */
  is_course: boolean;
  /** Overall rank (fastest = 1), when defined. */
  all_time_rank: number | null;
  /** Total number of attempts on this segment/course (the "B" in "A/B"). */
  total_attempts: number;
  /** Seconds faster (negative) or slower (positive) than the prior attempt. */
  prior_delta_s: number | null;
  /** Seconds faster (negative) or slower (positive) than the best-ever attempt. */
  best_delta_s: number | null;
}

/** A single chart sample. x-axis is cumulative distance in meters (004-006). */
export interface ActivityElevationPoint {
  /** Cumulative distance at the sample (meters). */
  distance_m: number;
  /** Average elevation for the sample, in meters. */
  elevation_m: number;
}

/** A single heart-rate chart sample. x-axis is cumulative distance in meters (004-006). */
export interface ActivityHeartratePoint {
  /** Cumulative distance at the sample (meters). */
  distance_m: number;
  /** Average heart rate for the sample, in bpm; null when no HR data. */
  heartrate_bpm: number | null;
}

/** Chart series served with the report (009-006, reworked 004-006). */
export interface ActivityReportCharts {
  elevation: ActivityElevationPoint[];
  heartrate: ActivityHeartratePoint[];
}

/** Prev/next navigation across the qualifying-activity set (004-006). */
export interface ActivityReportNav {
  /** Prior (older) qualifying activity id, or null when on the oldest. */
  prev_activity_id: number | null;
  /** Next (newer) qualifying activity id, or null when on the newest. */
  next_activity_id: number | null;
}

/** One running-efficiency metric: current attempt vs prior-10 course average. */
export interface ActivityEfficiencyMetric {
  /** Current attempt's value, when recorded. */
  current: number | null;
  /** Mean over the prior 10 attempts at the same course, when any exist. */
  prior10_avg: number | null;
}

/**
 * Running-efficiency bullet-chart data (004-006). Present only for run /
 * trail-run efforts on a course; null otherwise (replaces
 * header.show_efficiency_placeholder).
 */
export interface ActivityReportEfficiency {
  avg_cadence: ActivityEfficiencyMetric;
  avg_stride_length: ActivityEfficiencyMetric;
  avg_gct: ActivityEfficiencyMetric;
  avg_vert_ratio: ActivityEfficiencyMetric;
}

/** Baseline identifiers used across the unified comparison screen. */
export type BaselineKey = 'prior' | 'best_cycle' | 'best_365' | 'all_time';

/** Display labels for comparison baselines. */
export const BASELINE_LABELS: Record<BaselineKey, string> = {
  prior: 'Prior',
  best_cycle: 'Best cycle',
  best_365: 'Best 365',
  all_time: 'All-time',
};

/** Unified metric snapshot for one activity or course effort. */
export interface ActivityMetricSnapshot {
  /** Activity identifier. */
  activity_id: number | null;
  /** Effort start timestamp (ISO 8601). */
  start_time_utc: string | null;
  /** Elapsed duration in seconds. */
  elapsed_duration_s: number | null;
  /** Pace in seconds per mile. */
  pace_s_per_mi: number | null;
  /** Formatted pace text (m:ss/mi). */
  pace_str: string | null;
  /** Average heart rate (bpm). */
  avg_hr: number | null;
  /** Maximum heart rate (bpm). */
  max_hr: number | null;
  /** Total elevation gain (ft). */
  elevation_gain_ft: number | null;
  /** VO2 max at the time of the effort. */
  vo2_max_value: number | null;
  /** Resting heart rate while asleep (bpm). */
  resting_hr_asleep: number | null;
  /** Resting heart rate while awake (bpm). */
  resting_hr_awake: number | null;
  /** Weight at the time of the effort (lb). */
  weight_lb: number | null;
  /** Body-fat percent. */
  fat_pct: number | null;
  /** Muscle percent. */
  muscle_pct: number | null;
  /** Acute training load. */
  training_load_acute: number | null;
  /** Training load percent; null when unavailable. */
  training_load_pct: number | null;
  /** Sleep hours before the effort. */
  sleep_hours: number | null;
  /** Sleep score. */
  sleep_score: number | null;
  /** Awake hours before the effort. */
  awake_hours: number | null;
  /** Average performance condition. */
  avg_perf: number | null;
  /** Average cadence (spm). */
  avg_cadence: number | null;
  /** Average stride length (cm). */
  avg_stride_length: number | null;
  /** Average ground contact time (ms). */
  avg_gct: number | null;
  /** Average vertical oscillation (cm). */
  avg_vert_osc: number | null;
  /** Average vertical ratio (%). */
  avg_vert_ratio: number | null;
  /** Average ground contact balance left percent. */
  avg_balance: number | null;
  /** Average air temperature (F). */
  avg_temp: number | null;
  /** Altitude acclimation (m); null when unavailable. */
  altitude_acclimation_m: number | null;
  /** Heat acclimation percent. */
  heat_acclimation_pct: number | null;
  /** Caffeine logged in the 2 h before start (mg). */
  caffeine_2h_mg: number | null;
  /** Calories logged in the 2 h before start (kcal). */
  kcal_2h: number | null;
  /** Calories logged in the 12 h before start (kcal). */
  kcal_12h: number | null;
}

/** Pre-activity nutrition lookback totals from food.diary_entries. */
export interface ActivityNutritionSnapshot {
  /** Caffeine logged in the 2 h before start (mg). */
  caffeine_2h_mg: number | null;
  /** Calories logged in the 2 h before start (kcal). */
  kcal_2h: number | null;
  /** Calories logged in the 12 h before start (kcal). */
  kcal_12h: number | null;
}

/** Precomputed or on-demand per-mile split summary. */
export interface ActivityMileSplit {
  /** 1-based mile index. */
  mile_number: number;
  /** Distance covered in this split (meters). */
  distance_m: number;
  /** Elapsed duration for this split (seconds). */
  elapsed_s: number | null;
  /** Split pace (seconds per mile). */
  pace_s_per_mi: number | null;
  /** Average heart rate for this split (bpm). */
  avg_hr: number | null;
  /** Elevation gain in this split (ft). */
  elevation_gain_ft: number | null;
  /** Average cadence for this split (spm). */
  avg_cadence: number | null;
  /** Average stride length for this split (cm). */
  avg_stride_length: number | null;
  /** Average ground contact time for this split (ms). */
  avg_gct: number | null;
  /** True when the final split is shorter than a full mile. */
  is_partial: boolean;
}

/** A comparison baseline effort (prior, best_cycle, best_365, all_time) for a course. */
export interface ActivityBaseline {
  /** Baseline identifier. */
  key: BaselineKey | string;
  /** Display label (e.g. 'Prior', 'All-time'). */
  label: string;
  /** Baseline activity id. */
  activity_id: number | null;
  /** Baseline start timestamp (ISO 8601). */
  start_time_utc: string | null;
  /** Metric snapshot for the baseline effort. */
  metrics: ActivityMetricSnapshot;
  /** Per-mile splits for the baseline effort. */
  mile_splits: ActivityMileSplit[];
}

/** Single downsampled point aligned by cumulative distance for overlay charts. */
export interface ActivityAlignedSeriesPoint {
  /** Cumulative distance (meters). */
  distance_m: number;
  /** Current effort elevation (m). */
  elevation_m: number | null;
  /** Current effort heart rate (bpm). */
  heartrate_bpm: number | null;
  /** Current effort pace (s/mi). */
  pace_s_per_mi: number | null;
  /** Prior baseline heart rate (bpm). */
  prior_heartrate_bpm: number | null;
  /** All-time baseline heart rate (bpm). */
  all_time_heartrate_bpm: number | null;
  /** Prior baseline pace (s/mi). */
  prior_pace_s_per_mi: number | null;
  /** All-time baseline pace (s/mi). */
  all_time_pace_s_per_mi: number | null;
}

/** One distinct effort on a course for the effort distribution chart. */
export interface ActivityEffortPoint {
  /** Effort activity id. */
  activity_id: number;
  /** Effort start timestamp (ISO 8601). */
  start_time_utc: string | null;
  /** Effort duration in seconds. */
  elapsed_duration_s: number;
  /** All-time rank on the course (fastest = 1). */
  rank: number | null;
  /** True when this effort is the displayed activity. */
  is_current: boolean;
  /** True when this effort is the prior baseline. */
  is_prior: boolean;
  /** True when this effort is the all-time best baseline. */
  is_all_time: boolean;
  /** 1-minute histogram bucket floor. */
  bucket_minute: number | null;
}

/** Summary row returned by the Find Matching Activities search modal. */
export interface ActivitySearchMatch {
  /** Activity identifier. */
  activity_id: number;
  /** Activity name. */
  activity_name: string | null;
  /** Activity type. */
  activity_type_name: string | null;
  /** Start timestamp (ISO 8601). */
  start_time_utc: string | null;
  /** Activity distance (miles). */
  distance_mi: number | null;
  /** Elapsed duration (seconds). */
  elapsed_duration_s: number | null;
  /** Average heart rate (bpm). */
  avg_hr: number | null;
  /** Total elevation gain (ft). */
  elevation_gain_ft: number | null;
  /** Matched course name, when any. */
  course_name: string | null;
  /** Matched course segment id, when any. */
  segment_id: number | null;
}

/** Query parameters for GET /api/activities/search. */
export interface ActivitySearchQuery {
  activity_type?: string | null;
  min_distance_mi?: number | null;
  max_distance_mi?: number | null;
  limit?: number;
}

/** Full report for a single activity. */
export interface ActivityReport {
  /** The resolved activity id (footer caption). */
  activity_id: number;
  /** Prev/next navigation across the qualifying-activity set. */
  nav: ActivityReportNav;
  /** Summary header metrics. */
  header: ActivityReportHeader;
  /** The matched course row, when the activity is a course effort; else null. */
  course: ActivityReportSegment | null;
  /** Crossed non-course segments (excludes the course row itself). */
  segments: ActivityReportSegment[];
  /** True when the report has any course or segment rows (drives FR-5 nav). */
  has_segments: boolean;
  /** Efficiency bullet data for run/trail-run course efforts; else null. */
  efficiency: ActivityReportEfficiency | null;
  /** Chart series (elevation, heart rate) keyed by cumulative distance. */
  charts: ActivityReportCharts;
  /** Simplified course path as [lon, lat] pairs (bare shape; no basemap). */
  course_path: number[][];
  /** True when the activity has no prior comparable course effort. */
  is_first_attempt?: boolean;
  /** True when GPS path coordinates are available for this activity. */
  has_gps?: boolean;
  /** Unified metric snapshot for the displayed activity. */
  metrics?: ActivityMetricSnapshot | null;
  /** Comparison baselines keyed by 'prior', 'best_cycle', 'best_365', 'all_time'. */
  baselines?: Partial<Record<BaselineKey, ActivityBaseline | null>>;
  /** Distance-aligned overlay series for charts. */
  aligned_series?: ActivityAlignedSeriesPoint[];
  /** Distinct course efforts for the distribution chart. */
  effort_distribution?: ActivityEffortPoint[];
  /** Per-mile split summaries for the displayed activity. */
  mile_splits?: ActivityMileSplit[];
  /** Pre-activity nutrition lookback snapshot. */
  nutrition?: ActivityNutritionSnapshot | null;
  /** Comparable historical efforts for scorecard spread stats. */
  comparable_history?: ActivityMetricSnapshot[];
}