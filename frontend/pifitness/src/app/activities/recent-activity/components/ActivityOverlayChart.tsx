'use client';

import React, { useMemo } from 'react';
import {
  Chart as ChartJS,
  LinearScale,
  PointElement,
  LineElement,
  Filler,
  Tooltip,
  type ChartDataset,
  type ChartOptions,
  type Plugin,
} from 'chart.js';
import { Line } from 'react-chartjs-2';
import { niceDomain, niceTicks, robustRange } from '@/lib/chart-scaling';
import type { ActivityAlignedSeriesPoint } from '@/lib/types/activity-report';

ChartJS.register(LinearScale, PointElement, LineElement, Filler, Tooltip);

export interface ActivityOverlayChartProps {
  /** Distance-aligned samples for the current activity. */
  currentSeries: ActivityAlignedSeriesPoint[];
  /** Optional baseline heart-rate points in `{ distance_m, heartrate_bpm }` form. */
  baselineSeries?: Array<{ distance_m: number; heartrate_bpm: number | null }> | null;
  /** Label for the selected baseline overlay (e.g. 'All-time', 'Prior'). */
  baselineLabel: string;
  /** Total activity distance in miles. */
  distanceMi: number;
  /** Raw median heart rate (bpm) for the reference line. */
  hrMedian: number | null;
  /** Raw max heart rate (bpm) for the reference line. */
  hrMax: number | null;
}

const METERS_PER_MILE = 1609.344;
const METERS_TO_FEET = 3.28084;

function medianOf(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

/**
 * Apply a rolling median over a small window (approximating ~15 s on the
 * distance-resampled grid) for visual smoothing only; displayed stats stay raw.
 */
function rollingMedianSeries(
  points: Array<{ x: number; y: number }>,
  halfWindow = 2,
): Array<{ x: number; y: number }> {
  if (points.length <= 2) return points;
  return points.map((pt, idx) => {
    const start = Math.max(0, idx - halfWindow);
    const end = Math.min(points.length - 1, idx + halfWindow);
    const slice: number[] = [];
    for (let i = start; i <= end; i += 1) {
      slice.push(points[i].y);
    }
    return { x: pt.x, y: medianOf(slice) };
  });
}

function buildReferenceLinesPlugin(
  lines: Array<{ value: number; label: string; color: string }>,
): Plugin<'line'> {
  return {
    id: 'overlayHrRefLines',
    afterDatasetsDraw(chart) {
      const { ctx, chartArea, scales } = chart;
      if (!chartArea || !scales.y) return;
      ctx.save();
      ctx.font = '11px ui-sans-serif, system-ui, sans-serif';
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      for (const ln of lines) {
        const y = scales.y.getPixelForValue(ln.value);
        if (y < chartArea.top - 2 || y > chartArea.bottom + 2) continue;
        ctx.beginPath();
        ctx.setLineDash([4, 4]);
        ctx.strokeStyle = ln.color;
        ctx.lineWidth = 1;
        ctx.globalAlpha = 0.45;
        ctx.moveTo(chartArea.left, y);
        ctx.lineTo(chartArea.right, y);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.globalAlpha = 0.85;
        ctx.fillStyle = ln.color;
        ctx.fillText(ln.label, chartArea.left + 4, y - 7);
      }
      ctx.restore();
    },
  };
}

/**
 * Distance-aligned heart rate and elevation overlay chart.
 * X-axis is cumulative miles (0 to next 0.5 mi); HR uses a robust data-fit
 * domain (never forced to zero); elevation fills the bottom third under HR.
 */
export function ActivityOverlayChart({
  currentSeries,
  baselineSeries,
  baselineLabel,
  distanceMi,
  hrMedian,
  hrMax,
}: ActivityOverlayChartProps): React.JSX.Element | null {
  const computed = useMemo(() => {
    if (!currentSeries || currentSeries.length === 0) return null;

    const currentHrRaw = currentSeries
      .filter((p) => typeof p.heartrate_bpm === 'number' && Number.isFinite(p.heartrate_bpm))
      .map((p) => ({ x: p.distance_m / METERS_PER_MILE, y: p.heartrate_bpm as number }));

    const elevRaw = currentSeries
      .filter((p) => typeof p.elevation_m === 'number' && Number.isFinite(p.elevation_m))
      .map((p) => ({ x: p.distance_m / METERS_PER_MILE, y: (p.elevation_m as number) * METERS_TO_FEET }));

    const baseSource =
      baselineSeries && baselineSeries.length > 0
        ? baselineSeries
        : currentSeries.map((p) => ({
            distance_m: p.distance_m,
            heartrate_bpm: p.prior_heartrate_bpm,
          }));

    const baseHrRaw = baseSource
      .filter((p) => typeof p.heartrate_bpm === 'number' && Number.isFinite(p.heartrate_bpm))
      .map((p) => ({ x: p.distance_m / METERS_PER_MILE, y: p.heartrate_bpm as number }));

    if (currentHrRaw.length === 0 && elevRaw.length === 0) return null;

    const maxCurMi =
      distanceMi > 0
        ? distanceMi
        : Math.max(
            0,
            ...currentSeries.map((p) => p.distance_m / METERS_PER_MILE),
          );
    const xMax = Math.max(0.5, Math.ceil(maxCurMi * 2) / 2);
    const xStep = xMax > 8 ? 2 : 1;
    const xTicks: number[] = [];
    for (let t = 0; t <= xMax + 1e-6; t += xStep) {
      xTicks.push(Number(t.toFixed(1)));
    }

    const baseMaxMi =
      baseHrRaw.length > 0 ? baseHrRaw[baseHrRaw.length - 1].x : null;
    const baselineShorter = baseMaxMi != null && maxCurMi - baseMaxMi > 0.25;

    const currentHrSmooth = rollingMedianSeries(currentHrRaw, 2);
    const baseHrSmooth = rollingMedianSeries(baseHrRaw, 2);

    const allHrValues = [
      ...currentHrRaw.map((p) => p.y),
      ...baseHrRaw.map((p) => p.y),
    ];
    const robust = robustRange(allHrValues, 2, 99.5);
    const hrInclude: number[] = [];
    if (hrMedian != null && Number.isFinite(hrMedian)) hrInclude.push(hrMedian);
    if (hrMax != null && Number.isFinite(hrMax)) hrInclude.push(hrMax);

    const hrDomainValues = robust ? [robust[0] - 4, robust[1] + 4] : [];
    const [hrMin, hrMaxDomain] = niceDomain(hrDomainValues, {
      pad: 0,
      minSpan: 30,
      include: hrInclude,
    });
    const hrTicks = niceTicks([hrMin, hrMaxDomain], 5);

    const elevVals = elevRaw.map((p) => p.y);
    const elevMinRaw = elevVals.length > 0 ? Math.min(...elevVals) : 0;
    const elevMaxRaw = elevVals.length > 0 ? Math.max(...elevVals) : 100;
    const elevSpan = Math.max(100, elevMaxRaw - elevMinRaw);
    // Keep elevation fill in the bottom third of the chart area.
    const elevAxisMax = elevMinRaw + elevSpan * 3;

    const refLines: Array<{ value: number; label: string; color: string }> = [];
    if (hrMedian != null && Number.isFinite(hrMedian)) {
      refLines.push({
        value: hrMedian,
        label: `Med ${Math.round(hrMedian)} bpm`,
        color: '#c5d0e2',
      });
    }
    if (hrMax != null && Number.isFinite(hrMax)) {
      refLines.push({
        value: hrMax,
        label: `Max ${Math.round(hrMax)} bpm`,
        color: '#ff9f5a',
      });
    }

    return {
      xMax,
      xTicks,
      hrMin,
      hrMaxDomain,
      hrTicks,
      elevMinRaw,
      elevMaxRaw,
      elevAxisMax,
      currentHrSmooth,
      baseHrSmooth,
      elevRaw,
      baselineShorter,
      baseMaxMi,
      refLines,
    };
  }, [currentSeries, baselineSeries, distanceMi, hrMedian, hrMax]);

  if (!computed) return null;

  const datasets: ChartDataset<'line', Array<{ x: number; y: number }>>[] = [];

  if (computed.elevRaw.length > 0) {
    datasets.push({
      label: 'Elevation (ft)',
      data: computed.elevRaw,
      yAxisID: 'yElev',
      borderColor: 'rgba(169, 184, 207, 0.25)',
      backgroundColor: '#32415e',
      borderWidth: 1,
      pointRadius: 0,
      fill: 'start',
      tension: 0.2,
      order: 3,
    });
  }

  if (computed.baseHrSmooth.length > 0) {
    datasets.push({
      label: `${baselineLabel} HR`,
      data: computed.baseHrSmooth,
      yAxisID: 'y',
      borderColor: 'rgba(197, 208, 226, 0.55)',
      borderDash: [5, 4],
      borderWidth: 1.5,
      pointRadius: 0,
      fill: false,
      tension: 0.25,
      order: 2,
    });
  }

  if (computed.currentHrSmooth.length > 0) {
    datasets.push({
      label: 'This run HR',
      data: computed.currentHrSmooth,
      yAxisID: 'y',
      borderColor: '#ff7a7a',
      borderWidth: 2,
      pointRadius: 0,
      fill: false,
      tension: 0.25,
      order: 1,
    });
  }

  const options: ChartOptions<'line'> = {
    responsive: true,
    maintainAspectRatio: false,
    animation: false,
    interaction: { mode: 'nearest', axis: 'x', intersect: false },
    plugins: {
      legend: { display: false },
      tooltip: {
        backgroundColor: '#0f1729',
        borderColor: '#2c3a55',
        borderWidth: 1,
        titleColor: '#e8edf5',
        bodyColor: '#c5d0e2',
        callbacks: {
          title: (items) => {
            const x = items[0]?.parsed?.x;
            return x != null ? `${x.toFixed(2)} mi` : '';
          },
          label: (item) => {
            const y = item.parsed?.y;
            if (y == null) return '';
            if (item.dataset.yAxisID === 'yElev') {
              return `Elevation: ${Math.round(y)} ft`;
            }
            return `${item.dataset.label}: ${Math.round(y)} bpm`;
          },
        },
      },
    },
    scales: {
      x: {
        type: 'linear',
        min: 0,
        max: computed.xMax,
        grid: { color: 'rgba(44, 58, 85, 0.45)' },
        border: { display: false },
        ticks: {
          color: '#a9b8cf',
          font: { size: 11 },
          callback: (val) => `${Number(val).toFixed(0)} mi`,
        },
        afterBuildTicks: (axis) => {
          axis.ticks = computed.xTicks.map((v) => ({ value: v }));
        },
      },
      y: {
        type: 'linear',
        min: computed.hrMin,
        max: computed.hrMaxDomain,
        grid: { color: 'rgba(44, 58, 85, 0.45)' },
        border: { display: false },
        ticks: {
          color: '#a9b8cf',
          font: { size: 11 },
          callback: (val) => `${Math.round(Number(val))}`,
        },
        afterBuildTicks: (axis) => {
          axis.ticks = computed.hrTicks.map((v) => ({ value: v }));
        },
      },
      yElev: {
        type: 'linear',
        display: false,
        min: computed.elevMinRaw,
        max: computed.elevAxisMax,
      },
    },
  };

  const refPlugin = buildReferenceLinesPlugin(computed.refLines);

  return (
    <section
      className="rounded-[14px] border border-[#2c3a55] bg-[#1c2740] p-3.5"
      aria-label={`Heart rate and elevation overlay chart compared with ${baselineLabel}`}
    >
      <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-3">
          <h2 className="text-sm font-semibold text-[#e8edf5]">
            Heart rate &amp; elevation
          </h2>
          <div className="flex items-center gap-2.5 text-[11px] text-[#a9b8cf]">
            <span className="inline-flex items-center gap-1">
              <span className="h-0.5 w-3 bg-[#ff7a7a]" aria-hidden="true" />
              This run
            </span>
            {computed.baseHrSmooth.length > 0 ? (
              <span className="inline-flex items-center gap-1">
                <span
                  className="h-0 w-3 border-t border-dashed border-[#c5d0e2]/70"
                  aria-hidden="true"
                />
                {baselineLabel}
              </span>
            ) : null}
          </div>
        </div>
        {computed.elevRaw.length > 0 ? (
          <span className="text-[11px] text-[#7f8fa8] tabular-nums">
            Elev {Math.round(computed.elevMinRaw)}–{Math.round(computed.elevMaxRaw)} ft
          </span>
        ) : null}
      </div>

      <div className="h-[220px] w-full">
        <Line data={{ datasets }} options={options} plugins={[refPlugin]} />
      </div>

      {computed.baselineShorter && computed.baseMaxMi != null ? (
        <p className="mt-2 text-xs text-[#a9b8cf]">
          {baselineLabel} overlay ends at {computed.baseMaxMi.toFixed(1)} mi (shorter than this run).
        </p>
      ) : null}
    </section>
  );
}
