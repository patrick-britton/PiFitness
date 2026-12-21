'use client';

import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { API } from '@/lib/api-client';
import { useUIStore } from '@/stores/uiStore';
import {
  BASELINE_LABELS,
  type ActivityMetricSnapshot,
  type ActivityReport,
  type ActivityReportSegment,
  type BaselineKey,
} from '@/lib/types/activity-report';
import {
  STEP_LABELS,
  type ProcessStepEvent,
  type ProcessStepId,
  type ProcessStepStartEvent,
} from '@/lib/types/activity-processing';
import LeaderboardTable from '../leaderboards/components/LeaderboardTable';
import { ActivityHeader } from './components/ActivityHeader';
import {
  BaselineChips,
  HeroCard,
  ScorecardCard,
  SegmentsCard,
  SpeedFitnessEfficiencyCard,
} from './components/ComparisonCards';
import { EffortDistributionChart } from './components/EffortDistributionChart';
import { CourseMatchModal } from './components/CourseMatchModal';
import { FindMatchingModal } from './components/FindMatchingModal';
import { MetricAndSplitTables } from './components/MetricAndSplitTables';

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

function ReportSkeleton(): React.JSX.Element {
  return (
    <div className="flex flex-col gap-3" aria-busy="true" aria-label="Loading activity report">
      <div className="h-[184px] animate-pulse rounded-[14px] border border-[#2c3a55] bg-[#1c2740]" />
      <div className="flex gap-2">
        {[1, 2, 3, 4].map((idx) => (
          <div
            key={idx}
            className="h-11 w-24 animate-pulse rounded-xl border border-[#2c3a55] bg-[#1c2740]"
          />
        ))}
      </div>
      <div className="h-[264px] animate-pulse rounded-[14px] border border-[#2c3a55] bg-[#1c2740]" />
      <div className="h-[168px] animate-pulse rounded-[14px] border border-[#2c3a55] bg-[#1c2740]" />
      <div className="h-[240px] animate-pulse rounded-[14px] border border-[#2c3a55] bg-[#1c2740]" />
    </div>
  );
}

/**
 * Embedded leaderboard screen opened when tapping a course or segment row.
 * Wraps the shared `LeaderboardTable` in `embedded` mode.
 */
function EmbeddedLeaderboardScreen({
  segment,
  onClose,
}: {
  segment: ActivityReportSegment;
  onClose: () => void;
}) {
  return (
    <div className="flex flex-col gap-3">
      <div className="flex items-center justify-between gap-3 rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3.5">
        <div className="min-w-0">
          <p className="truncate text-base font-semibold text-[#e8edf5]">
            {segment.name}
          </p>
          <p className="text-xs text-[#a9b8cf]">Segment leaderboard</p>
        </div>
        <button
          type="button"
          onClick={onClose}
          aria-label={`Close ${segment.name} leaderboard and return to report`}
          className="flex h-11 w-11 shrink-0 items-center justify-center rounded-xl border border-[#2c3a55] bg-[#26334f] text-lg font-semibold text-[#e8edf5] transition-colors hover:bg-[#2d3d5e]"
        >
          ×
        </button>
      </div>
      <LeaderboardTable
        segmentId={segment.segment_id}
        segmentName={segment.name}
        embedded
      />
    </div>
  );
}

export default function RecentActivityPage() {
  const { setActiveSubPage } = useUIStore();

  const [report, setReport] = useState<ActivityReport | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selectedBaseline, setSelectedBaseline] = useState<BaselineKey>('prior');
  const [selectedSegmentId, setSelectedSegmentId] = useState<number | null>(null);
  const [searchOpen, setSearchOpen] = useState(false);
  const [courseMatchOpen, setCourseMatchOpen] = useState(false);
  const [postprocessing, setPostprocessing] = useState(false);
  const [activeProcessStep, setActiveProcessStep] = useState<ProcessStepId | null>(null);
  const [processError, setProcessError] = useState<string | null>(null);
  const [toastMessage, setToastMessage] = useState<string | null>(null);

  const fetchReport = useCallback(async (activityId?: number) => {
    setLoading(true);
    setError(null);
    setSelectedSegmentId(null);
    setToastMessage(null);
    try {
      const data = await API.activities.getReport(activityId);
      setReport(data);

      const availableKeys = BASELINE_FALLBACK_ORDER.filter((key) =>
        Boolean(data.baselines?.[key]),
      );
      if (availableKeys.length > 0 && !availableKeys.includes('prior')) {
        setSelectedBaseline(availableKeys[0]);
      } else {
        setSelectedBaseline('prior');
      }
    } catch (err) {
      setReport(null);
      setError(err instanceof Error ? err.message : 'Failed to load activity report');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    setActiveSubPage('recent-activity');
    fetchReport();
  }, [setActiveSubPage, fetchReport]);

  const handleRefresh = useCallback(async () => {
    if (!report?.activity_id || postprocessing) return;
    setPostprocessing(true);
    setProcessError(null);
    setActiveProcessStep('sync_activities');
    try {
      const onStep = (event: ProcessStepStartEvent | ProcessStepEvent) => {
        if (event.status === 'running') {
          setActiveProcessStep(event.step_id);
        } else if (event.status === 'error' && event.error) {
          setProcessError(event.error);
        }
      };

      const terminal = await API.activities.processActivity(
        { mode: 'last_run', music: 'no_music' },
        onStep,
      );

      if (!terminal.success) {
        const message = terminal.error || 'Processing failed';
        setProcessError(message);
        setToastMessage(message);
        window.setTimeout(() => setToastMessage(null), 5000);
        return;
      }

      setToastMessage('Processing complete. Refreshing report…');
      window.setTimeout(() => setToastMessage(null), 3500);
      await fetchReport(report.activity_id);
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Processing failed';
      setProcessError(message);
      setToastMessage(message);
      window.setTimeout(() => setToastMessage(null), 5000);
    } finally {
      setPostprocessing(false);
      setActiveProcessStep(null);
    }
  }, [report?.activity_id, postprocessing, fetchReport]);

  const goPrev = useCallback(() => {
    const prevId = report?.nav.prev_activity_id;
    if (prevId != null) fetchReport(prevId);
  }, [report?.nav.prev_activity_id, fetchReport]);

  const goNext = useCallback(() => {
    const nextId = report?.nav.next_activity_id;
    if (nextId != null) fetchReport(nextId);
  }, [report?.nav.next_activity_id, fetchReport]);

  const handleSelectActivity = useCallback(
    (activityId: number) => {
      setSearchOpen(false);
      fetchReport(activityId);
    },
    [fetchReport],
  );

  const selectedSegment = useMemo(() => {
    if (!report || selectedSegmentId == null) return undefined;
    return (
      report.segments.find((s) => s.segment_id === selectedSegmentId) ??
      (report.course?.segment_id === selectedSegmentId ? report.course : undefined)
    );
  }, [report, selectedSegmentId]);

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

  const hasGps = Boolean(
    report &&
      report.has_gps !== false &&
      Array.isArray(report.course_path) &&
      report.course_path.length > 1,
  );
  const hasDistanceSeries = Boolean(report?.aligned_series && report.aligned_series.length > 0);
  const isUnprocessed = Boolean(report && !hasGps && !hasDistanceSeries);
  const isFirstAttempt = Boolean(report?.is_first_attempt);

  if (selectedSegment) {
    return (
      <main className="min-h-screen bg-[#0f1729] px-4 py-4 text-[#e8edf5]">
        <div className="mx-auto max-w-2xl">
          <EmbeddedLeaderboardScreen
            segment={selectedSegment}
            onClose={() => setSelectedSegmentId(null)}
          />
        </div>
      </main>
    );
  }

  return (
    <main className="min-h-screen bg-[#0f1729] px-4 py-4 text-[#e8edf5]">
      <div className="mx-auto flex max-w-2xl flex-col gap-3">
        <ActivityHeader
          report={report}
          loading={loading}
          postprocessing={postprocessing}
          onPrev={goPrev}
          onNext={goNext}
          onRefresh={handleRefresh}
          onOpenSearch={() => setSearchOpen(true)}
          onMatchCourse={
            report && report.is_first_attempt && report.has_gps !== false
              ? () => setCourseMatchOpen(true)
              : undefined
          }
        />

        {toastMessage ? (
          <div
            role="status"
            aria-live="polite"
            className="flex items-center justify-between gap-2 rounded-[14px] border border-[#2c3a55] bg-[#1c2740] px-3.5 py-2.5 text-sm text-[#c5d0e2]"
          >
            <span>{toastMessage}</span>
            <button
              type="button"
              onClick={() => setToastMessage(null)}
              aria-label="Dismiss notification"
              className="flex h-8 w-8 items-center justify-center rounded-lg text-[#a9b8cf] hover:bg-[#26334f]"
            >
              ×
            </button>
          </div>
        ) : null}

        {loading && !report ? <ReportSkeleton /> : null}

        {error && !loading ? (
          <section className="rounded-[14px] border border-[#ff9f5a]/40 bg-[#1c2740] p-4">
            <h2 className="text-sm font-semibold text-[#ff9f5a]">
              Unable to load report
            </h2>
            <p className="mt-1 text-sm text-[#c5d0e2]">{error}</p>
            <button
              type="button"
              onClick={() => fetchReport()}
              className="mt-3 min-h-[44px] rounded-xl bg-[#2f6df6] px-4 text-sm font-semibold text-white"
            >
              Retry
            </button>
          </section>
        ) : null}

        {!loading && !error && !report ? (
          <section className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-6 text-center">
            <p className="text-sm text-[#a9b8cf]">No recent activity found.</p>
          </section>
        ) : null}

        {report && currentSnapshot ? (
          <>
            {isUnprocessed ? (
              <div className="flex flex-col gap-2 rounded-[14px] border border-[#ff9f5a]/30 bg-[#1c2740] px-3.5 py-2.5 text-sm text-[#c5d0e2]">
                <div className="flex items-center justify-between gap-3">
                  <span>
                    {postprocessing && activeProcessStep
                      ? `Processing: ${STEP_LABELS[activeProcessStep]}`
                      : 'No GPS or distance-aligned telemetry recorded for this activity.'}
                  </span>
                  <button
                    type="button"
                    onClick={handleRefresh}
                    disabled={postprocessing}
                    className="inline-flex min-h-[44px] shrink-0 items-center gap-2 rounded-xl border border-[#2c3a55] bg-[#26334f] px-3 text-xs font-semibold text-[#e8edf5] disabled:opacity-60"
                  >
                    {postprocessing ? (
                      <span
                        className="h-3.5 w-3.5 animate-spin rounded-full border-2 border-[#e8edf5]/30 border-t-[#6cb2ff]"
                        aria-hidden="true"
                      />
                    ) : null}
                    <span>{postprocessing ? 'Processing…' : 'Process'}</span>
                  </button>
                </div>
                {processError ? (
                  <p className="text-xs text-[#ff9f5a]">{processError}</p>
                ) : null}
              </div>
            ) : null}

            {!isUnprocessed && postprocessing && activeProcessStep ? (
              <div
                role="status"
                aria-live="polite"
                className="flex items-center gap-2.5 rounded-[14px] border border-[#2c3a55] bg-[#1c2740] px-3.5 py-2.5 text-sm text-[#c5d0e2]"
              >
                <span
                  className="h-3.5 w-3.5 shrink-0 animate-spin rounded-full border-2 border-[#e8edf5]/30 border-t-[#6cb2ff]"
                  aria-hidden="true"
                />
                <span>{STEP_LABELS[activeProcessStep]}</span>
              </div>
            ) : null}

            <HeroCard report={report} />

            {!isUnprocessed ? (
              <>
                {hasGps && report.segments.some((s) => !s.is_course) ? (
                  <SegmentsCard
                    course={report.course}
                    segments={report.segments}
                    onSelectSegment={setSelectedSegmentId}
                  />
                ) : null}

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

                <MetricAndSplitTables report={report} />
              </>
            ) : null}

            <footer className="border-t border-[#2c3a55] pt-3 pb-4 text-center text-xs text-[#7f8fa8] tabular-nums">
              Activity ID #{report.activity_id}
            </footer>
          </>
        ) : null}
      </div>

      <FindMatchingModal
        open={searchOpen}
        initialType={report?.header.activity_type_name ?? null}
        initialDistanceMi={report?.header.distance_mi ?? null}
        onClose={() => setSearchOpen(false)}
        onSelect={handleSelectActivity}
      />

      <CourseMatchModal
        open={courseMatchOpen}
        activityId={report?.activity_id ?? null}
        onClose={() => setCourseMatchOpen(false)}
        onMatched={(segmentName) => {
          setToastMessage(`Matched to ${segmentName}.`);
          if (report?.activity_id != null) {
            void fetchReport(report.activity_id);
          }
        }}
      />
    </main>
  );
}
