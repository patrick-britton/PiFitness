'use client';

import React, { useMemo } from 'react';
import {
  DIRECTION_COLORS,
  METRIC_GROUPS,
  MISSING_VALUE,
  formatDeltaWithDirection,
  formatDurationMSS,
  formatMetricValue,
  getMetricDefinition,
  readSnapshotNumber,
  type MetricDefinition,
} from '@/lib/comparison-metrics';
import type {
  ActivityMetricSnapshot,
  ActivityMileSplit,
  ActivityReport,
} from '@/lib/types/activity-report';

export interface MetricAndSplitTablesProps {
  /** Loaded activity report containing metrics, baselines, nutrition, and mile splits. */
  report: ActivityReport;
  /** When false (default), renders only the Mile splits card because metric groups are blended into ScorecardCard. */
  showMetricTables?: boolean;
  /** When true, omits the Mile splits card when report.header.distance_mi < 1. */
  hideSplitsUnderOneMile?: boolean;
}

function resolveCurrentSnapshot(report: ActivityReport): ActivityMetricSnapshot {
  const base = report.metrics;
  return {
    activity_id: base?.activity_id ?? report.activity_id,
    start_time_utc: base?.start_time_utc ?? report.header.start_utc,
    elapsed_duration_s: base?.elapsed_duration_s ?? report.header.total_time_s,
    pace_s_per_mi:
      base?.pace_s_per_mi ??
      (report.header.distance_mi > 0 && report.header.total_time_s > 0
        ? report.header.total_time_s / report.header.distance_mi
        : null),
    pace_str: base?.pace_str ?? report.header.pace_display,
    avg_hr: base?.avg_hr ?? report.header.hr_median,
    max_hr: base?.max_hr ?? report.header.hr_max,
    elevation_gain_ft:
      base?.elevation_gain_ft ??
      (report.header.elevation_m_gain != null
        ? report.header.elevation_m_gain * 3.28084
        : null),
    vo2_max_value: base?.vo2_max_value ?? null,
    resting_hr_asleep: base?.resting_hr_asleep ?? null,
    resting_hr_awake: base?.resting_hr_awake ?? null,
    weight_lb: base?.weight_lb ?? null,
    fat_pct: base?.fat_pct ?? null,
    muscle_pct: base?.muscle_pct ?? null,
    training_load_acute: base?.training_load_acute ?? null,
    training_load_pct: base?.training_load_pct ?? null,
    sleep_hours: base?.sleep_hours ?? null,
    sleep_score: base?.sleep_score ?? null,
    awake_hours: base?.awake_hours ?? null,
    avg_perf: base?.avg_perf ?? null,
    avg_cadence: base?.avg_cadence ?? null,
    avg_stride_length: base?.avg_stride_length ?? null,
    avg_gct: base?.avg_gct ?? null,
    avg_vert_osc: base?.avg_vert_osc ?? null,
    avg_vert_ratio: base?.avg_vert_ratio ?? null,
    avg_balance: base?.avg_balance ?? null,
    avg_temp: base?.avg_temp ?? null,
    altitude_acclimation_m: base?.altitude_acclimation_m ?? null,
    heat_acclimation_pct: base?.heat_acclimation_pct ?? null,
    caffeine_2h_mg: base?.caffeine_2h_mg ?? report.nutrition?.caffeine_2h_mg ?? null,
    kcal_2h: base?.kcal_2h ?? report.nutrition?.kcal_2h ?? null,
    kcal_12h: base?.kcal_12h ?? report.nutrition?.kcal_12h ?? null,
  };
}

function renderMetricDelta(
  def: MetricDefinition,
  cur: number | null,
  base: number | null,
): React.JSX.Element {
  const formatted = formatDeltaWithDirection(def, cur, base);
  return (
    <span className="font-semibold tabular-nums" style={{ color: formatted.color }}>
      {formatted.text}
    </span>
  );
}

/**
 * Six grouped real HTML `<table scope>` metric tables (including Nutrition)
 * plus the per-mile splits table with Avg row and fastest/slowest highlights.
 */
export function MetricAndSplitTables({
  report,
  showMetricTables = false,
  hideSplitsUnderOneMile = false,
}: MetricAndSplitTablesProps): React.JSX.Element {
  const isFirstAttempt = Boolean(report.is_first_attempt);
  const current = useMemo(() => resolveCurrentSnapshot(report), [report]);
  const prior = report.baselines?.prior?.metrics ?? null;
  const allTime = report.baselines?.all_time?.metrics ?? null;

  const currentSplits = report.mile_splits ?? [];
  const priorSplits = report.baselines?.prior?.mile_splits ?? [];
  const allTimeSplits = report.baselines?.all_time?.mile_splits ?? [];

  const paceDef = getMetricDefinition('pace_s_per_mi')!;

  const { priorByMile, allTimeByMile, fastestMile, slowestMile, avgPace, avgHr } = useMemo(() => {
    const pMap = new Map<number, ActivityMileSplit>();
    for (const s of priorSplits) pMap.set(s.mile_number, s);

    const aMap = new Map<number, ActivityMileSplit>();
    for (const s of allTimeSplits) aMap.set(s.mile_number, s);

    const fullMiles = currentSplits.filter(
      (s) => !s.is_partial && typeof s.pace_s_per_mi === 'number' && Number.isFinite(s.pace_s_per_mi),
    );
    let fastest: number | null = null;
    let slowest: number | null = null;
    if (fullMiles.length >= 2) {
      let minP = Infinity;
      let maxP = -Infinity;
      for (const s of fullMiles) {
        const p = s.pace_s_per_mi as number;
        if (p < minP) {
          minP = p;
          fastest = s.mile_number;
        }
        if (p > maxP) {
          maxP = p;
          slowest = s.mile_number;
        }
      }
    }

    const paceValues = currentSplits
      .map((s) => s.pace_s_per_mi)
      .filter((v): v is number => typeof v === 'number' && Number.isFinite(v));
    const hrValues = currentSplits
      .map((s) => s.avg_hr)
      .filter((v): v is number => typeof v === 'number' && Number.isFinite(v));

    return {
      priorByMile: pMap,
      allTimeByMile: aMap,
      fastestMile: fastest,
      slowestMile: slowest,
      avgPace:
        paceValues.length > 0
          ? paceValues.reduce((sum, v) => sum + v, 0) / paceValues.length
          : null,
      avgHr:
        hrValues.length > 0
          ? hrValues.reduce((sum, v) => sum + v, 0) / hrValues.length
          : null,
    };
  }, [currentSplits, priorSplits, allTimeSplits]);

  return (
    <div className="flex flex-col gap-3">
      {/* All Metrics — 6 grouped real HTML tables (optional when blended into ScorecardCard) */}
      {showMetricTables ? (
        <section
          className="flex flex-col gap-3"
          aria-label="All metrics grouped comparison tables"
        >
          {METRIC_GROUPS.map((group) => (
          <div
            key={group.key}
            className="overflow-hidden rounded-[14px] border border-[#2c3a55] bg-[#1c2740]"
          >
            <div className="border-b border-[#2c3a55] px-3.5 py-2.5">
              <h2 className="text-sm font-semibold text-[#e8edf5]">{group.label}</h2>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full border-collapse text-sm">
                <thead>
                  <tr className="border-b border-[#2c3a55]/70 text-[11px] font-medium uppercase tracking-wide text-[#7f8fa8]">
                    <th scope="col" className="px-3.5 py-2 text-left">
                      Metric
                    </th>
                    <th scope="col" className="px-3 py-2 text-right">
                      This run
                    </th>
                    {!isFirstAttempt ? (
                      <>
                        <th scope="col" className="px-3 py-2 text-right">
                          Δ Prior
                        </th>
                        <th scope="col" className="px-3.5 py-2 text-right">
                          Δ All-time
                        </th>
                      </>
                    ) : null}
                  </tr>
                </thead>
                <tbody>
                  {group.metrics.map((def) => {
                    const curVal = readSnapshotNumber(current, def.key);
                    const priorVal = readSnapshotNumber(prior, def.key);
                    const allTimeVal = readSnapshotNumber(allTime, def.key);
                    return (
                      <tr
                        key={def.key}
                        className="border-b border-[#2c3a55]/40 last:border-b-0"
                      >
                        <th
                          scope="row"
                          className="px-3.5 py-2.5 text-left text-xs font-medium text-[#c5d0e2]"
                        >
                          {def.label}
                        </th>
                        <td className="px-3 py-2.5 text-right text-xs font-semibold text-[#e8edf5] tabular-nums">
                          {formatMetricValue(def, curVal)}
                        </td>
                        {!isFirstAttempt ? (
                          <>
                            <td className="px-3 py-2.5 text-right text-xs">
                              {renderMetricDelta(def, curVal, priorVal)}
                            </td>
                            <td className="px-3.5 py-2.5 text-right text-xs">
                              {renderMetricDelta(def, curVal, allTimeVal)}
                            </td>
                          </>
                        ) : null}
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>
        ))}
        </section>
      ) : null}

      {/* Mile splits table */}
      {currentSplits.length > 0 && (!hideSplitsUnderOneMile || report.header.distance_mi >= 1) ? (
        <section
          className="overflow-hidden rounded-[14px] border border-[#2c3a55] bg-[#1c2740]"
          aria-label="Mile splits comparison table"
        >
          <div className="flex items-baseline justify-between border-b border-[#2c3a55] px-3.5 py-2.5">
            <h2 className="text-sm font-semibold text-[#e8edf5]">Mile splits</h2>
            <span className="text-[11px] text-[#7f8fa8]">
              Fastest / slowest full mile highlighted
            </span>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full border-collapse text-sm">
              <thead>
                <tr className="border-b border-[#2c3a55]/70 text-[11px] font-medium uppercase tracking-wide text-[#7f8fa8]">
                  <th scope="col" className="px-3.5 py-2 text-left">
                    Mile
                  </th>
                  <th scope="col" className="px-3 py-2 text-right">
                    Pace
                  </th>
                  <th scope="col" className="px-3 py-2 text-right">
                    HR
                  </th>
                  {!isFirstAttempt ? (
                    <>
                      <th scope="col" className="px-3 py-2 text-right">
                        Δ Prior
                      </th>
                      <th scope="col" className="px-3.5 py-2 text-right">
                        Δ All-time
                      </th>
                    </>
                  ) : null}
                </tr>
              </thead>
              <tbody>
                {currentSplits.map((split) => {
                  const isFastest = split.mile_number === fastestMile;
                  const isSlowest = split.mile_number === slowestMile;
                  const priorSplit = priorByMile.get(split.mile_number);
                  const allTimeSplit = allTimeByMile.get(split.mile_number);
                  const mileLabel = split.is_partial
                    ? `${(split.distance_m / 1609.344).toFixed(1)}`
                    : String(split.mile_number);

                  return (
                    <tr
                      key={split.mile_number}
                      className="border-b border-[#2c3a55]/40 last:border-b-0"
                      style={
                        isFastest
                          ? { backgroundColor: 'rgba(108, 178, 255, 0.12)' }
                          : isSlowest
                            ? { backgroundColor: 'rgba(255, 159, 90, 0.12)' }
                            : undefined
                      }
                    >
                      <th
                        scope="row"
                        className="px-3.5 py-2.5 text-left text-xs font-semibold tabular-nums text-[#e8edf5]"
                      >
                        {mileLabel}
                        {isFastest ? (
                          <span
                            className="ml-1.5 text-[10px] font-medium"
                            style={{ color: DIRECTION_COLORS.better }}
                          >
                            Fastest
                          </span>
                        ) : isSlowest ? (
                          <span
                            className="ml-1.5 text-[10px] font-medium"
                            style={{ color: DIRECTION_COLORS.worse }}
                          >
                            Slowest
                          </span>
                        ) : null}
                      </th>
                      <td className="px-3 py-2.5 text-right text-xs font-semibold text-[#e8edf5] tabular-nums">
                        {split.pace_s_per_mi != null
                          ? `${formatDurationMSS(split.pace_s_per_mi)}/mi`
                          : MISSING_VALUE}
                      </td>
                      <td className="px-3 py-2.5 text-right text-xs text-[#c5d0e2] tabular-nums">
                        {split.avg_hr != null ? `${Math.round(split.avg_hr)}` : MISSING_VALUE}
                      </td>
                      {!isFirstAttempt ? (
                        <>
                          <td className="px-3 py-2.5 text-right text-xs">
                            {renderMetricDelta(
                              paceDef,
                              split.pace_s_per_mi,
                              priorSplit?.pace_s_per_mi ?? null,
                            )}
                          </td>
                          <td className="px-3.5 py-2.5 text-right text-xs">
                            {renderMetricDelta(
                              paceDef,
                              split.pace_s_per_mi,
                              allTimeSplit?.pace_s_per_mi ?? null,
                            )}
                          </td>
                        </>
                      ) : null}
                    </tr>
                  );
                })}

                <tr className="border-t border-[#2c3a55] bg-[#26334f]/50">
                  <th
                    scope="row"
                    className="px-3.5 py-2.5 text-left text-xs font-bold text-[#e8edf5]"
                  >
                    Avg
                  </th>
                  <td className="px-3 py-2.5 text-right text-xs font-bold text-[#e8edf5] tabular-nums">
                    {avgPace != null ? `${formatDurationMSS(avgPace)}/mi` : MISSING_VALUE}
                  </td>
                  <td className="px-3 py-2.5 text-right text-xs font-bold text-[#c5d0e2] tabular-nums">
                    {avgHr != null ? `${Math.round(avgHr)}` : MISSING_VALUE}
                  </td>
                  {!isFirstAttempt ? (
                    <>
                      <td className="px-3 py-2.5 text-right text-xs text-[#7f8fa8]">
                        {MISSING_VALUE}
                      </td>
                      <td className="px-3.5 py-2.5 text-right text-xs text-[#7f8fa8]">
                        {MISSING_VALUE}
                      </td>
                    </>
                  ) : null}
                </tr>
              </tbody>
            </table>
          </div>
        </section>
      ) : null}
    </div>
  );
}
