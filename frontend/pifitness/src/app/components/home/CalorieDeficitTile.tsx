/**
 * CalorieDeficitTile — Active rolling 24-hour calorie deficit tile.
 *
 * Displays the current net balance and daily base burn rate (with source
 * label). Clicking opens a modal with a 24-hour Chart.js line chart of the
 * 96 fifteen-minute buckets and interactive food/activity event markers.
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
  type ChartOptions,
  type ChartData,
} from 'chart.js';
import 'chartjs-adapter-date-fns';
import { Line } from 'react-chartjs-2';
import CloseIcon from '@mui/icons-material/Close';
import ShowChartIcon from '@mui/icons-material/ShowChart';
import { useCalorieDeficit } from '@/hooks/useHome';
import type { CalorieDeficitEvent, CalorieDeficitPoint } from '@/lib/types/home-contract';

ChartJS.register(TimeScale, LinearScale, PointElement, LineElement, Tooltip, Legend, Filler);

interface EventPointDatum {
  x: number;
  y: number;
  event: CalorieDeficitEvent;
}

function findBalanceAt(series: CalorieDeficitPoint[], tsMs: number): number {
  if (series.length === 0) return 0;
  let best = series[0];
  let bestDiff = Math.abs(new Date(series[0].ts_utc).getTime() - tsMs);
  for (let i = 1; i < series.length; i += 1) {
    const t = new Date(series[i].ts_utc).getTime();
    const diff = Math.abs(t - tsMs);
    if (diff < bestDiff) {
      bestDiff = diff;
      best = series[i];
    }
  }
  return best.balance_kcal;
}

function formatKcal(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—';
  const rounded = Math.round(value);
  const sign = rounded > 0 ? '+' : '';
  return `${sign}${rounded.toLocaleString()} kcal`;
}

function formatSourceLabel(source: 'adaptive' | 'body_comp_fallback' | 'unavailable'): string {
  if (source === 'adaptive') return 'Adaptive (28d)';
  if (source === 'body_comp_fallback') return 'Body comp BMR';
  return 'Unavailable';
}

export default function CalorieDeficitTile() {
  const { data, isLoading, isError } = useCalorieDeficit();
  const [open, setOpen] = useState(false);

  const chartData = useMemo<ChartData<'line', Array<{ x: number; y: number } | EventPointDatum>>>(() => {
    const series = data?.series ?? [];
    const events = data?.events ?? [];

    const linePoints = series.map((pt) => ({
      x: new Date(pt.ts_utc).getTime(),
      y: pt.balance_kcal,
    }));

    const foodPoints: EventPointDatum[] = [];
    const activityPoints: EventPointDatum[] = [];

    for (const ev of events) {
      const tsMs = new Date(ev.ts_utc).getTime();
      if (Number.isNaN(tsMs)) continue;
      const datum: EventPointDatum = {
        x: tsMs,
        y: findBalanceAt(series, tsMs),
        event: ev,
      };
      if (ev.type === 'food') {
        foodPoints.push(datum);
      } else {
        activityPoints.push(datum);
      }
    }

    return {
      datasets: [
        {
          label: 'Net balance (kcal)',
          data: linePoints,
          borderColor: 'rgb(59, 130, 246)',
          backgroundColor: 'rgba(59, 130, 246, 0.12)',
          borderWidth: 2,
          pointRadius: 0,
          pointHoverRadius: 4,
          tension: 0.15,
          fill: true,
        },
        {
          label: 'Food',
          data: foodPoints,
          showLine: false,
          pointRadius: 5,
          pointHoverRadius: 7,
          pointBackgroundColor: 'rgb(245, 158, 11)',
          pointBorderColor: 'rgb(255, 255, 255)',
          pointBorderWidth: 1.5,
          borderColor: 'rgb(245, 158, 11)',
        },
        {
          label: 'Activity',
          data: activityPoints,
          showLine: false,
          pointRadius: 5,
          pointHoverRadius: 7,
          pointBackgroundColor: 'rgb(16, 185, 129)',
          pointBorderColor: 'rgb(255, 255, 255)',
          pointBorderWidth: 1.5,
          borderColor: 'rgb(16, 185, 129)',
        },
      ],
    };
  }, [data]);

  const chartOptions = useMemo<ChartOptions<'line'>>(
    () => ({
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
            unit: 'hour',
            displayFormats: {
              hour: 'ha',
            },
          },
          ticks: {
            maxTicksLimit: 7,
          },
        },
        y: {
          ticks: {
            callback: (val) => `${val}`,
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
              const raw = first.raw as { x?: number; event?: CalorieDeficitEvent };
              const ts = raw?.event ? new Date(raw.event.ts_utc) : new Date(raw?.x ?? first.parsed.x ?? 0);
              return Number.isNaN(ts.getTime())
                ? ''
                : ts.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
            },
            label: (ctx) => {
              const raw = ctx.raw as Partial<EventPointDatum>;
              if (raw?.event) {
                const sign = raw.event.kcal > 0 ? '+' : '';
                return `${raw.event.label}: ${sign}${Math.round(raw.event.kcal)} kcal`;
              }
              return `Balance: ${formatKcal(ctx.parsed.y)}`;
            },
          },
        },
      },
    }),
    []
  );

  const unavailable = !data || data.base_rate_source === 'unavailable';
  const deficitValue = data?.current_deficit_kcal ?? null;
  const isDeficit = deficitValue !== null && deficitValue < 0;

  return (
    <>
      <button
        type="button"
        onClick={() => setOpen(true)}
        disabled={isLoading || isError || unavailable}
        className="w-full text-left rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-900 px-4 py-3 shadow-sm hover:bg-gray-50 dark:hover:bg-gray-800/80 disabled:hover:bg-white dark:disabled:hover:bg-gray-900 transition-colors"
      >
        <div className="flex items-start justify-between gap-2">
          <div className="min-w-0">
            <div className="text-xs font-medium text-gray-500 dark:text-gray-400">
              Active Calorie Balance (24h)
            </div>
            {isLoading ? (
              <div className="mt-1 text-lg font-semibold text-gray-400 dark:text-gray-500">
                Loading…
              </div>
            ) : isError ? (
              <div className="mt-1 text-sm font-medium text-red-600 dark:text-red-400">
                Unable to load calorie balance
              </div>
            ) : unavailable ? (
              <div className="mt-1 text-sm font-medium text-gray-600 dark:text-gray-400">
                Base rate unavailable (no body composition data)
              </div>
            ) : (
              <>
                <div
                  className={`mt-1 text-2xl font-bold tabular-nums ${
                    isDeficit
                      ? 'text-emerald-600 dark:text-emerald-400'
                      : 'text-amber-600 dark:text-amber-400'
                  }`}
                >
                  {formatKcal(deficitValue)}
                </div>
                <div className="mt-0.5 text-xs text-gray-500 dark:text-gray-400">
                  Base rate:{' '}
                  {data.base_rate_kcal_per_day !== null && Number.isFinite(data.base_rate_kcal_per_day)
                    ? `${Math.round(data.base_rate_kcal_per_day).toLocaleString()} kcal/day`
                    : '—'}{' '}
                  · {formatSourceLabel(data.base_rate_source)}
                </div>
              </>
            )}
          </div>
          <ShowChartIcon className="text-blue-500 dark:text-blue-400 shrink-0 mt-0.5" fontSize="small" />
        </div>
      </button>

      {open && data && !unavailable && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-3"
          role="dialog"
          aria-modal="true"
          aria-label="24-hour calorie balance chart"
          onClick={() => setOpen(false)}
        >
          <div
            className="w-full max-w-lg max-h-[88vh] overflow-hidden rounded-lg bg-white dark:bg-gray-900 border border-gray-200 dark:border-gray-700 shadow-lg flex flex-col"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between px-4 py-3 border-b border-gray-200 dark:border-gray-700">
              <div>
                <h2 className="text-sm font-semibold text-gray-900 dark:text-gray-100">
                  24h Active Calorie Balance
                </h2>
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  {formatKcal(deficitValue)} · Base{' '}
                  {data.base_rate_kcal_per_day !== null
                    ? `${Math.round(data.base_rate_kcal_per_day).toLocaleString()} kcal/day`
                    : '—'}{' '}
                  ({formatSourceLabel(data.base_rate_source)})
                </p>
              </div>
              <button
                type="button"
                aria-label="Close calorie balance chart"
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
