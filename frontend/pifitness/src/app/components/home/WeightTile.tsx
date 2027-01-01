/**
 * WeightTile — Latest weight, 7-day delta, streak badge, and sparkline.
 *
 * Clicking opens a modal with a 30-day Chart.js weight history chart,
 * step-function target reference line(s), and a target-independent forward
 * projection line buffered +/-5 lb around in-range weights and targets.
 */

'use client';

import { useMemo, useState } from 'react';
import {
  Chart as ChartJS,
  TimeScale,
  LinearScale,
  PointElement,
  LineElement,
  Tooltip,
  Legend,
  Filler,
  type ChartData,
  type ChartOptions,
} from 'chart.js';
import 'chartjs-adapter-date-fns';
import { Line } from 'react-chartjs-2';
import CloseIcon from '@mui/icons-material/Close';
import MonitorWeightIcon from '@mui/icons-material/MonitorWeight';
import { useWeightSummary } from '@/hooks/useHome';
import type { WeightPoint, WeightTargetPeriod } from '@/lib/types/home-contract';

ChartJS.register(TimeScale, LinearScale, PointElement, LineElement, Tooltip, Legend, Filler);

function formatLb(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—';
  return `${value.toFixed(1)} lb`;
}

function formatDeltaLb(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '7d: —';
  const sign = value > 0 ? '+' : '';
  return `7d: ${sign}${value.toFixed(1)} lb`;
}

function Sparkline({ points }: { points: WeightPoint[] }) {
  if (points.length < 2) {
    return (
      <div className="h-9 w-24 flex items-center justify-center text-[10px] text-gray-400 dark:text-gray-500">
        No 7d trend
      </div>
    );
  }

  const values = points.map((p) => p.weight_lb);
  const minVal = Math.min(...values);
  const maxVal = Math.max(...values);
  const range = Math.max(0.5, maxVal - minVal);
  const width = 96;
  const height = 36;
  const pad = 3;

  const coords = points.map((p, idx) => {
    const x = pad + (idx / (points.length - 1)) * (width - pad * 2);
    const y = pad + (1 - (p.weight_lb - minVal) / range) * (height - pad * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  return (
    <svg
      width={width}
      height={height}
      viewBox={`0 0 ${width} ${height}`}
      className="shrink-0 overflow-visible"
      aria-label="7-day weight sparkline"
    >
      <polyline
        fill="none"
        stroke="rgb(59, 130, 246)"
        strokeWidth="2"
        strokeLinecap="round"
        strokeLinejoin="round"
        points={coords.join(' ')}
      />
    </svg>
  );
}

function buildTargetStepSeries(
  periods: WeightTargetPeriod[],
  windowStartMs: number,
  windowEndMs: number
): Array<{ x: number; y: number }> {
  if (periods.length === 0) return [];
  const stepPoints: Array<{ x: number; y: number }> = [];

  for (const period of periods) {
    const startMs = new Date(period.start_ts_utc).getTime();
    const endMs = period.end_ts_utc ? new Date(period.end_ts_utc).getTime() : windowEndMs;
    if (Number.isNaN(startMs) || Number.isNaN(endMs)) continue;
    if (endMs < windowStartMs || startMs > windowEndMs) continue;

    const clampedStart = Math.max(startMs, windowStartMs);
    const clampedEnd = Math.min(endMs, windowEndMs);
    if (clampedEnd < clampedStart) continue;

    if (stepPoints.length > 0 && stepPoints[stepPoints.length - 1].x < clampedStart) {
      stepPoints.push({ x: clampedStart, y: stepPoints[stepPoints.length - 1].y });
    }
    stepPoints.push({ x: clampedStart, y: period.weight_lb });
    stepPoints.push({ x: clampedEnd, y: period.weight_lb });
  }

  return stepPoints;
}

export default function WeightTile() {
  const { data, isLoading, isError } = useWeightSummary();
  const [open, setOpen] = useState(false);

  const hasData = Boolean(data && data.latest_weight_lb !== null);

  const { chartData, chartOptions } = useMemo<{
    chartData: ChartData<'line', Array<{ x: number; y: number }>>;
    chartOptions: ChartOptions<'line'>;
  }>(() => {
    const history = data?.history_30d ?? [];
    const projection = data?.projection ?? [];
    const targetPeriods = data?.target_periods ?? [];

    const historyPoints = history
      .map((p) => ({ x: new Date(p.ts_utc).getTime(), y: p.weight_lb }))
      .filter((p) => !Number.isNaN(p.x));

    const projectionPoints = projection
      .map((p) => ({ x: new Date(p.ts_utc).getTime(), y: p.weight_lb }))
      .filter((p) => !Number.isNaN(p.x));

    const allX = [...historyPoints.map((p) => p.x), ...projectionPoints.map((p) => p.x)];
    const nowMs = Date.now();
    const windowStartMs = allX.length > 0 ? Math.min(...allX) : nowMs - 30 * 86_400_000;
    const windowEndMs = allX.length > 0 ? Math.max(...allX) : nowMs + 30 * 86_400_000;

    const targetPoints = buildTargetStepSeries(targetPeriods, windowStartMs, windowEndMs);

    const inRangeValues = [
      ...historyPoints.map((p) => p.y),
      ...projectionPoints.map((p) => p.y),
      ...targetPoints.map((p) => p.y),
    ];

    const yMin = inRangeValues.length > 0 ? Math.floor(Math.min(...inRangeValues) - 5) : undefined;
    const yMax = inRangeValues.length > 0 ? Math.ceil(Math.max(...inRangeValues) + 5) : undefined;

    return {
      chartData: {
        datasets: [
          {
            label: 'Weight (30d)',
            data: historyPoints,
            borderColor: 'rgb(59, 130, 246)',
            backgroundColor: 'rgba(59, 130, 246, 0.12)',
            borderWidth: 2,
            pointRadius: 2.5,
            pointHoverRadius: 5,
            tension: 0.15,
            fill: false,
          },
          {
            label: 'Projection',
            data: projectionPoints,
            borderColor: 'rgb(16, 185, 129)',
            borderDash: [6, 4],
            borderWidth: 2,
            pointRadius: 0,
            pointHoverRadius: 4,
            tension: 0,
            fill: false,
          },
          {
            label: 'Target',
            data: targetPoints,
            borderColor: 'rgb(245, 158, 11)',
            borderDash: [3, 3],
            borderWidth: 2,
            pointRadius: 0,
            pointHoverRadius: 4,
            stepped: 'before',
            fill: false,
          },
        ],
      },
      chartOptions: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: {
          mode: 'nearest',
          intersect: false,
        },
        scales: {
          x: {
            type: 'time',
            time: {
              unit: 'day',
              displayFormats: {
                day: 'MMM d',
              },
            },
            ticks: {
              maxTicksLimit: 7,
            },
          },
          y: {
            min: yMin,
            max: yMax,
            ticks: {
              callback: (val) => `${val} lb`,
            },
          },
        },
        plugins: {
          legend: {
            display: true,
            position: 'bottom',
          },
          tooltip: {
            callbacks: {
              title: (items) => {
                const first = items[0];
                if (!first) return '';
                const d = new Date(first.parsed.x ?? 0);
                return Number.isNaN(d.getTime())
                  ? ''
                  : d.toLocaleDateString([], { month: 'short', day: 'numeric', year: 'numeric' });
              },
              label: (ctx) => `${ctx.dataset.label}: ${formatLb(ctx.parsed.y)}`,
            },
          },
        },
      },
    };
  }, [data]);

  const deltaValue = data?.delta_7d_lb ?? null;
  const deltaClass =
    deltaValue === null
      ? 'text-gray-500 dark:text-gray-400'
      : deltaValue <= 0
      ? 'text-emerald-600 dark:text-emerald-400'
      : 'text-amber-600 dark:text-amber-400';

  return (
    <>
      <button
        type="button"
        onClick={() => setOpen(true)}
        disabled={isLoading || isError || !hasData}
        className="w-full text-left rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-900 px-4 py-3 shadow-sm hover:bg-gray-50 dark:hover:bg-gray-800/80 disabled:hover:bg-white dark:disabled:hover:bg-gray-900 transition-colors"
      >
        <div className="flex items-center justify-between gap-3">
          <div className="min-w-0 flex-1">
            <div className="flex items-center gap-2 text-xs font-medium text-gray-500 dark:text-gray-400">
              <span>Weight</span>
              {hasData && data && (
                <span className="inline-flex items-center rounded-full bg-blue-50 dark:bg-blue-950/60 px-2 py-0.5 text-[10px] font-semibold text-blue-700 dark:text-blue-300">
                  {data.streak_days}d streak
                </span>
              )}
            </div>

            {isLoading ? (
              <div className="mt-1 text-lg font-semibold text-gray-400 dark:text-gray-500">
                Loading…
              </div>
            ) : isError ? (
              <div className="mt-1 text-sm font-medium text-red-600 dark:text-red-400">
                Unable to load weight summary
              </div>
            ) : !hasData || !data ? (
              <div className="mt-1 text-sm font-medium text-gray-600 dark:text-gray-400">
                No weight entries yet
              </div>
            ) : (
              <>
                <div className="mt-1 text-2xl font-bold tabular-nums text-gray-900 dark:text-gray-100">
                  {formatLb(data.latest_weight_lb)}
                </div>
                <div className={`mt-0.5 text-xs font-medium tabular-nums ${deltaClass}`}>
                  {formatDeltaLb(data.delta_7d_lb)}
                </div>
              </>
            )}
          </div>

          <div className="flex items-center gap-2 shrink-0">
            {hasData && data && <Sparkline points={data.sparkline_7d} />}
            <MonitorWeightIcon className="text-blue-500 dark:text-blue-400" fontSize="small" />
          </div>
        </div>
      </button>

      {open && hasData && data && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-3"
          role="dialog"
          aria-modal="true"
          aria-label="Weight history and projection chart"
          onClick={() => setOpen(false)}
        >
          <div
            className="w-full max-w-lg max-h-[88vh] overflow-hidden rounded-lg bg-white dark:bg-gray-900 border border-gray-200 dark:border-gray-700 shadow-lg flex flex-col"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between px-4 py-3 border-b border-gray-200 dark:border-gray-700">
              <div>
                <h2 className="text-sm font-semibold text-gray-900 dark:text-gray-100">
                  Weight (30d + Projection)
                </h2>
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  {formatLb(data.latest_weight_lb)} · {formatDeltaLb(data.delta_7d_lb)} ·{' '}
                  {data.streak_days}d streak
                </p>
              </div>
              <button
                type="button"
                aria-label="Close weight chart"
                onClick={() => setOpen(false)}
                className="p-1 rounded hover:bg-gray-100 dark:hover:bg-gray-800 text-gray-600 dark:text-gray-300"
              >
                <CloseIcon fontSize="small" />
              </button>
            </div>

            <div className="p-3">
              <div className="h-64 w-full">
                <Line data={chartData} options={chartOptions} />
              </div>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
