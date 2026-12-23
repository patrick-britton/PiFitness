'use client';

import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { API } from '@/lib/api-client';
import {
  BASELINE_LABELS,
  type ActivityMetricSnapshot,
  type ActivityReport,
  type BaselineKey,
} from '@/lib/types/activity-report';
import type { LeaderboardEffortSelection, SegmentVisuals } from '@/lib/types/leaderboards';
import {
  BaselineChips,
  HeroCard,
  ScorecardCard,
  SpeedFitnessEfficiencyCard,
} from '../../recent-activity/components/ComparisonCards';
import { EffortDistributionChart } from '../../recent-activity/components/EffortDistributionChart';
import { MetricAndSplitTables } from '../../recent-activity/components/MetricAndSplitTables';
import LeaderboardVisuals from './LeaderboardVisuals';

interface EffortRef {
  activity_id: number;
  activity_start_point: number;
  activity_end_point: number;
}

type SegmentReportPayload = ActivityReport & {
  segment_id?: number;
  segment_name?: string;
  is_course?: boolean;
  latest_effort?: EffortRef | null;
  baseline_efforts?: Partial<Record<BaselineKey, EffortRef>>;
};

export interface SegmentReportViewProps {
  /** Selected segment or course id. */
  segmentId: number;
  /** Display name of the selected segment or course. */
  segmentName: string;
  /** Restores the leaderboards list view. */
  onClose: () => void;
}

const BASELINE_FALLBACK_ORDER: ReadonlyArray<BaselineKey> = [
  'prior',
  'best_cycle',
  'best_365',
  'all_time',
];

function buildFallbackSnapshot(report: ActivityReport): ActivityMetricSnapshot {
  return {
    activity_id: report.activity_id,
    start_time_utc: report.header.start_utc,
    elapsed_duration_s: report.header.total_time_s,
    pace_s_per_mi:
      report.header.distance_mi > 0 && report.header.total_time_s > 0
        ? report.header.total_time_s / report.header.distance_mi
        : null,
    pace_str: report.header.pace_display,
    avg_hr: report.header.hr_median,
    max_hr: report.header.hr_max,
    elevation_gain_ft:
      report.header.elevation_m_gain != null
        ? report.header.elevation_m_gain * 3.28084
        : null,
    vo2_max_value: null,
    resting_hr_asleep: null,
    resting_hr_awake: null,
    weight_lb: null,
    fat_pct: null,
    muscle_pct: null,
    training_load_acute: null,
    training_load_pct: null,
    sleep_hours: null,
    sleep_score: null,
    awake_hours: null,
    avg_perf: null,
    avg_cadence: null,
    avg_stride_length: null,
    avg_gct: null,
    avg_vert_osc: null,
    avg_vert_ratio: null,
    avg_balance: null,
    avg_temp: null,
    altitude_acclimation_m: null,
    heat_acclimation_pct: null,
    caffeine_2h_mg: report.nutrition?.caffeine_2h_mg ?? null,
    kcal_2h: report.nutrition?.kcal_2h ?? null,
    kcal_12h: report.nutrition?.kcal_12h ?? null,
  };
}

function toEffortSelection(ref: EffortRef): LeaderboardEffortSelection {
  return {
    activity_id: ref.activity_id,
    start_point: ref.activity_start_point,
    end_point: ref.activity_end_point,
  };
}

function formatAttemptDate(report: ActivityReport): string {
  if (!report.header.start_utc) return '';
  const d = new Date(report.header.start_utc);
  if (Number.isNaN(d.getTime())) return '';
  return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric' });
}

/**
 * Drilled-in segment/course report reusing Recent Activity cards with an
 * embedded race replay launched from the HeroCard course outline.
 */
export function SegmentReportView({
  segmentId,
  segmentName,
  onClose,
}: SegmentReportViewProps): React.JSX.Element {
  const [report, setReport] = useState<SegmentReportPayload | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selectedBaseline, setSelectedBaseline] = useState<BaselineKey>('prior');

  const [visuals, setVisuals] = useState<SegmentVisuals | null>(null);
  const [raceLoading, setRaceLoading] = useState(false);
  const [raceError, setRaceError] = useState<string | null>(null);

  const loadReport = useCallback(async () => {
    setLoading(true);
    setError(null);
    setVisuals(null);
    setRaceError(null);
    try {
      const data = (await API.activities.getSegmentReport(segmentId)) as SegmentReportPayload;
      setReport(data);
      const availableKeys = BASELINE_FALLBACK_ORDER.filter((key) =>
        Boolean(data.baselines?.[key])
      );
      if (availableKeys.length > 0 && !availableKeys.includes('prior')) {
        setSelectedBaseline(availableKeys[0]);
      } else {
        setSelectedBaseline('prior');
      }
    } catch (err) {
      setReport(null);
      setError(err instanceof Error ? err.message : 'Failed to load segment report');
    } finally {
      setLoading(false);
    }
  }, [segmentId]);

  useEffect(() => {
    void loadReport();
  }, [loadReport]);

  const availableBaselines = useMemo<Partial<Record<BaselineKey, boolean>>>(() => {
    if (!report?.baselines) return {};
    return {
      prior: Boolean(report.baselines.prior),
      best_cycle: Boolean(report.baselines.best_cycle),
      best_365: Boolean(report.baselines.best_365),
      all_time: Boolean(report.baselines.all_time),
    };
  }, [report?.baselines]);

  const effectiveBaselineKey: BaselineKey = availableBaselines[selectedBaseline]
    ? selectedBaseline
    : (BASELINE_FALLBACK_ORDER.find((key) => availableBaselines[key]) ?? 'prior');

  const activeBaseline = report?.baselines?.[effectiveBaselineKey] ?? null;
  const activeBaselineLabel = BASELINE_LABELS[effectiveBaselineKey];

  const currentSnapshot = useMemo(() => {
    if (!report) return null;
    return report.metrics ?? buildFallbackSnapshot(report);
  }, [report]);

  const isFirstAttempt = Boolean(report?.is_first_attempt);
  const displayName = report?.segment_name || segmentName;
  const attemptDateLabel = report ? formatAttemptDate(report) : '';

  const handleOpenRace = useCallback(async () => {
    if (!report?.latest_effort || raceLoading) return;
    const selections: LeaderboardEffortSelection[] = [toEffortSelection(report.latest_effort)];
    const baselineRef = report.baseline_efforts?.[effectiveBaselineKey];
    if (
      baselineRef &&
      !(
        baselineRef.activity_id === report.latest_effort.activity_id &&
        baselineRef.activity_start_point === report.latest_effort.activity_start_point &&
        baselineRef.activity_end_point === report.latest_effort.activity_end_point
      )
    ) {
      selections.push(toEffortSelection(baselineRef));
    }

    setRaceLoading(true);
    setRaceError(null);
    try {
      const data = await API.activities.postLeaderboardVisuals({
        segment_id: report.segment_id ?? segmentId,
        efforts: selections,
      });
      setVisuals(data);
    } catch (err) {
      setRaceError(err instanceof Error ? err.message : 'Failed to load race view');
    } finally {
      setRaceLoading(false);
    }
  }, [report, effectiveBaselineKey, raceLoading, segmentId]);

  if (visuals) {
    return (
      <div className="space-y-3">
        <div className="flex items-center justify-between gap-3 rounded-[14px] border border-[#2c3a55] bg-[#1c2740] px-3.5 py-2.5 text-[#e8edf5]">
          <button
            type="button"
            onClick={() => setVisuals(null)}
            className="inline-flex min-h-[36px] shrink-0 items-center gap-1 rounded-lg border border-[#2c3a55] bg-[#26334f] px-3 text-xs font-semibold text-[#e8edf5] hover:bg-[#314163] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#58a6ff]"
          >
            ← Back to report
          </button>
          <p className="min-w-0 flex-1 truncate text-right text-sm font-semibold">
            {displayName}
          </p>
        </div>
        <LeaderboardVisuals visuals={visuals} />
      </div>
    );
  }

  return (
    <div className="mx-auto flex max-w-2xl flex-col gap-3 rounded-[16px] bg-[#0f1729] p-3 text-[#e8edf5]">
      <header className="flex items-center justify-between gap-3 rounded-[14px] border border-[#2c3a55] bg-[#1c2740] px-3.5 py-2.5">
        <div className="min-w-0 flex-1">
          <h2 className="truncate text-base font-semibold text-[#e8edf5]">{displayName}</h2>
          {attemptDateLabel ? (
            <p className="text-xs text-[#a9b8cf] tabular-nums">{attemptDateLabel}</p>
          ) : null}
        </div>
        <button
          type="button"
          onClick={onClose}
          aria-label={`Close ${displayName} and return to list`}
          className="flex h-9 w-9 shrink-0 items-center justify-center rounded-lg border border-[#2c3a55] bg-[#26334f] text-lg font-medium text-[#c5d0e2] hover:bg-[#314163] hover:text-white focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#58a6ff]"
        >
          ×
        </button>
      </header>

      {loading && !report ? (
        <div className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-6 text-center">
          <p className="text-sm text-[#a9b8cf]">Loading report…</p>
        </div>
      ) : null}

      {error && !loading ? (
        <section className="rounded-[14px] border border-[#ff9f5a]/40 bg-[#1c2740] p-4">
          <p className="text-sm font-semibold text-[#ff9f5a]">Unable to load report</p>
          <p className="mt-1 text-sm text-[#c5d0e2]">{error}</p>
          <button
            type="button"
            onClick={() => void loadReport()}
            className="mt-3 min-h-[40px] rounded-xl bg-[#2f6df6] px-4 text-sm font-semibold text-white"
          >
            Retry
          </button>
        </section>
      ) : null}

      {raceLoading ? (
        <div
          role="status"
          aria-live="polite"
          className="flex items-center gap-2 rounded-[14px] border border-[#2c3a55] bg-[#1c2740] px-3.5 py-2 text-xs text-[#c5d0e2]"
        >
          <span
            className="h-3.5 w-3.5 shrink-0 animate-spin rounded-full border-2 border-[#e8edf5]/30 border-t-[#6cb2ff]"
            aria-hidden="true"
          />
          <span>Loading race view…</span>
        </div>
      ) : null}

      {raceError ? (
        <div className="rounded-[14px] border border-[#ff9f5a]/40 bg-[#1c2740] px-3.5 py-2 text-xs text-[#ff9f5a]">
          {raceError}
        </div>
      ) : null}

      {report && currentSnapshot ? (
        <>
          <HeroCard
            report={report}
            onCourseOutlineClick={report.latest_effort ? () => void handleOpenRace() : undefined}
          />

          {!isFirstAttempt ? (
            <BaselineChips
              value={effectiveBaselineKey}
              onChange={setSelectedBaseline}
              available={availableBaselines}
            />
          ) : null}

          {!isFirstAttempt ? (
            <SpeedFitnessEfficiencyCard
              current={currentSnapshot}
              baseline={activeBaseline?.metrics ?? null}
              baselineLabel={activeBaselineLabel}
            />
          ) : null}

          <ScorecardCard
            current={currentSnapshot}
            baseline={activeBaseline?.metrics ?? null}
            baselineLabel={activeBaselineLabel}
            history={report.comparable_history ?? []}
            isFirstAttempt={isFirstAttempt}
            activityTypeName={report.header.activity_type_name}
          />

          {report.effort_distribution && report.effort_distribution.length > 0 ? (
            <EffortDistributionChart
              efforts={report.effort_distribution}
              currentActivityId={report.activity_id}
              activityTypeName={report.header.activity_type_name}
            />
          ) : null}

          <MetricAndSplitTables report={report} hideSplitsUnderOneMile />
        </>
      ) : null}
    </div>
  );
}
