'use client';

import { useState, useEffect, useCallback, useMemo, useRef } from 'react';
import { useViewportStore } from '@/stores/viewportStore';
import { API } from '@/lib/api-client';
import {
  SegmentListQuery,
  SegmentListRow,
  SegmentKindFilter,
  SegmentActivityTypeFilter,
} from '@/lib/types/leaderboards';
import { SegmentReportView } from './components/SegmentReportView';

/**
 * Leaderboards page.
 *
 * Compact single-row search + collapsible Filters drawer (Kind defaulting to
 * `'course'`, Min Distance, Reset), activity type pills directly below, and
 * sort chips (`Recent` default descending, `Distance`, `Climb`, `Efforts`).
 * Results render as single tappable two-line rows with no horizontal scroll:
 * line 1 shows ellipsis-truncated name and short single-line date (`Dec 20`,
 * with year for earlier years); line 2 shows aligned distance, green elevation
 * gain in meters, and effort count.
 *
 * Layout-aware for portrait / landscape / desktop and themed via Tailwind
 * dark: tokens.
 */

const DEFAULT_QUERY: SegmentListQuery = {
  name: '',
  kind: 'course',
  min_distance: 0,
  activity_type: null,
};

const KIND_OPTIONS: { value: SegmentKindFilter; label: string }[] = [
  { value: 'course', label: 'Course' },
  { value: 'segment', label: 'Segment' },
  { value: null, label: 'Both' },
];

type SortKey = 'last_effort' | 'distance_mi' | 'elevation_gain' | 'matched_activity_count';
type SortDir = 'asc' | 'desc';

const SORT_OPTIONS: { key: SortKey; label: string }[] = [
  { key: 'last_effort', label: 'Recent' },
  { key: 'distance_mi', label: 'Distance' },
  { key: 'elevation_gain', label: 'Climb' },
  { key: 'matched_activity_count', label: 'Efforts' },
];

/** Prettify raw DB activity-type strings (e.g. `trail_running` -> `Trail Running`). */
function prettyType(raw: string): string {
  return raw
    .split('_')
    .filter(Boolean)
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1).toLowerCase())
    .join(' ');
}

/** Map a raw `activity_type_name` to the canonical backend filter key. */
function canonicalTypeKey(raw: string): SegmentActivityTypeFilter {
  const v = raw.toLowerCase();
  if (v.includes('trail') && v.includes('run')) return 'Trail Run';
  if (v.includes('run') && !v.includes('trail')) return 'Run';
  if (v.includes('hik')) return 'Hike';
  if (v.includes('walk')) return 'Walk';
  if (v.includes('bik')) return 'Bike';
  if (v.includes('ski')) return 'Ski';
  return null;
}

/** Format an ISO-8601 date as `Dec 20` for the current year, or `Dec 20, 2025` for earlier years. */
function formatDate(iso: string | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '-';
  const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const base = `${months[d.getMonth()]} ${d.getDate()}`;
  return d.getFullYear() === new Date().getFullYear() ? base : `${base}, ${d.getFullYear()}`;
}

/**
 * Segmented single-select toggle used for Kind inside the Filters drawer.
 */
function ToggleGroup({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: string | null;
  options: { value: string | null; label: string }[];
  onChange: (v: string | null) => void;
}) {
  return (
    <div
      className="flex rounded-md bg-gray-100 dark:bg-gray-700 border border-gray-300 dark:border-gray-600 overflow-hidden"
      role="group"
      aria-label={label}
    >
      {options.map((opt) => {
        const active = (opt.value ?? null) === (value ?? null);
        return (
          <button
            key={opt.label}
            type="button"
            aria-pressed={active}
            onClick={() => onChange(opt.value ?? null)}
            className={`flex-1 px-2.5 py-1.5 text-xs font-medium whitespace-nowrap transition-colors ${
              active
                ? 'bg-blue-600 text-white'
                : 'text-gray-700 dark:text-gray-200 hover:bg-gray-200 dark:hover:bg-gray-600'
            }`}
          >
            {opt.label}
          </button>
        );
      })}
    </div>
  );
}

/**
 * Min-distance stepper: +/- buttons step 1 mile while preserving decimals.
 */
function MinDistanceStepper({
  value,
  inputCls,
  onChange,
}: {
  value: number;
  inputCls: string;
  onChange: (v: number) => void;
}) {
  const step = (delta: number) => onChange(Math.max(0, Math.round((value + delta) * 100) / 100));
  const btn =
    'w-7 flex-1 text-[10px] leading-none font-medium bg-gray-100 dark:bg-gray-700 text-gray-700 dark:text-gray-200 hover:bg-gray-200 dark:hover:bg-gray-600 focus:outline-none focus:ring-2 focus:ring-blue-500';
  return (
    <div className="flex">
      <input
        id="lb-min-dist"
        type="number"
        min={0}
        step="any"
        value={value}
        onChange={(e) => onChange(Math.max(0, Number(e.target.value) || 0))}
        className={`${inputCls} rounded-r-none border-r-0 [appearance:textfield] [&::-webkit-inner-spin-button]:appearance-none [&::-webkit-outer-spin-button]:appearance-none`}
      />
      <div className="flex flex-col">
        <button
          type="button"
          onClick={() => step(1)}
          aria-label="Increase minimum distance by 1 mile"
          className={`${btn} rounded-tr-md border border-gray-300 dark:border-gray-600`}
        >
          ▲
        </button>
        <button
          type="button"
          onClick={() => step(-1)}
          aria-label="Decrease minimum distance by 1 mile"
          className={`${btn} rounded-br-md border border-t-0 border-gray-300 dark:border-gray-600`}
        >
          ▼
        </button>
      </div>
    </div>
  );
}

export default function LeaderboardsPage() {
  const { layoutVariant } = useViewportStore();
  const isDesktop = layoutVariant === 'desktop';
  const isPortrait = layoutVariant === 'portrait';

  const [query, setQuery] = useState<SegmentListQuery>(DEFAULT_QUERY);
  const [rows, setRows] = useState<SegmentListRow[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selectedId, setSelectedId] = useState<number | null>(null);
  const [showLeaderboard, setShowLeaderboard] = useState(false);
  const [hasSearched, setHasSearched] = useState(false);
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [sort, setSort] = useState<{ key: SortKey; dir: SortDir }>({
    key: 'last_effort',
    dir: 'desc',
  });
  const [availableTypes, setAvailableTypes] = useState<string[]>([]);

  const fetchSegments = useCallback(async (q: SegmentListQuery) => {
    setLoading(true);
    setError(null);
    try {
      const data = await API.activities.getLeaderboardSegments(q);
      setRows(data);
      // Cache activity types from any unfiltered-by-type fetch so pills only
      // show types that actually have segments/courses.
      if (!q.activity_type) {
        setAvailableTypes(
          Array.from(
            new Set(data.map((r) => r.activity_type_name).filter((t): t is string => !!t))
          ).sort()
        );
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load segments');
      setRows([]);
    } finally {
      setLoading(false);
    }
  }, []);

  // Auto-apply filter changes server-side; debounce text input by 400ms.
  const prevQueryRef = useRef<SegmentListQuery | null>(null);
  useEffect(() => {
    const prev = prevQueryRef.current;
    prevQueryRef.current = query;
    const nameOnlyChanged =
      prev != null &&
      (prev.name || '') !== (query.name || '') &&
      prev.kind === query.kind &&
      prev.min_distance === query.min_distance &&
      prev.activity_type === query.activity_type;
    const timer = setTimeout(
      () => {
        setSelectedId(null);
        setHasSearched(true);
        fetchSegments(query);
      },
      nameOnlyChanged ? 400 : 0
    );
    return () => clearTimeout(timer);
  }, [query, fetchSegments]);

  const handleReset = useCallback(() => {
    setQuery(DEFAULT_QUERY);
    setSort({ key: 'last_effort', dir: 'desc' });
    setSelectedId(null);
    setShowLeaderboard(false);
  }, []);

  const handleSelect = useCallback((segmentId: number) => {
    setSelectedId(segmentId);
    setShowLeaderboard(true);
  }, []);

  const clearSelectedSegment = useCallback(() => {
    setSelectedId(null);
    setShowLeaderboard(false);
  }, []);

  /** Selecting a new sort chip starts descending; clicking the active chip flips direction. */
  const handleSort = useCallback((col: SortKey) => {
    setSort((prev) =>
      prev.key === col
        ? { key: col, dir: prev.dir === 'desc' ? 'asc' : 'desc' }
        : { key: col, dir: 'desc' }
    );
  }, []);

  // Client-side sort of fetched rows; nulls always sort last.
  const sortedRows = useMemo(() => {
    const dir = sort.dir === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      const av = a[sort.key];
      const bv = b[sort.key];
      if (av == null && bv == null) return 0;
      if (av == null) return 1;
      if (bv == null) return -1;
      if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir;
      return String(av).localeCompare(String(bv)) * dir;
    });
  }, [rows, sort]);

  const selectedRow = rows.find((r) => r.segment_id === selectedId) || null;
  const focusMode = selectedRow != null && showLeaderboard;
  const hasActiveDrawerFilters = query.kind !== DEFAULT_QUERY.kind || query.min_distance > 0;

  const inputCls =
    'w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 text-gray-900 dark:text-white px-3 py-2 text-sm focus:outline-none focus:ring-2 focus:ring-blue-500';
  const secondaryBtn =
    'px-3 py-1.5 text-xs font-medium rounded-md bg-white dark:bg-gray-800 text-gray-700 dark:text-gray-200 border border-gray-300 dark:border-gray-600 hover:bg-gray-50 dark:hover:bg-gray-700 focus:outline-none focus:ring-2 focus:ring-blue-500 transition-colors';

  const typeOptions: { value: SegmentActivityTypeFilter; label: string }[] = [
    { value: null, label: 'Any' },
    ...availableTypes.map((raw) => ({
      value: canonicalTypeKey(raw),
      label: prettyType(raw),
    })),
  ];

  const containerCls = isDesktop
    ? 'max-w-4xl mx-auto px-4 pt-3 pb-8 space-y-3'
    : isPortrait
      ? 'px-3 pt-2.5 pb-[calc(5.5rem+env(safe-area-inset-bottom))] space-y-2.5 overflow-x-hidden'
      : 'px-3 pt-2.5 pb-6 space-y-2.5 overflow-x-hidden';

  return (
    <div className={containerCls}>
      {!focusMode && (
        <div className="space-y-2.5">
          {/* Row 1: Search + Filters button on one row */}
          <div className="flex items-center gap-2 min-w-0">
            <label htmlFor="lb-name" className="sr-only">
              Search courses or segments
            </label>
            <input
              id="lb-name"
              type="search"
              placeholder="Search courses or segments..."
              value={query.name || ''}
              onChange={(e) => setQuery((q) => ({ ...q, name: e.target.value }))}
              className={`${inputCls} flex-1 min-w-0`}
            />
            <button
              type="button"
              aria-expanded={filtersOpen}
              aria-controls="lb-filters-drawer"
              onClick={() => setFiltersOpen((o) => !o)}
              className={`relative shrink-0 inline-flex items-center gap-1.5 px-3 py-2 text-sm font-medium rounded-md border transition-colors focus:outline-none focus:ring-2 focus:ring-blue-500 ${
                filtersOpen || hasActiveDrawerFilters
                  ? 'bg-blue-50 dark:bg-blue-900/30 border-blue-500 text-blue-700 dark:text-blue-200'
                  : 'bg-white dark:bg-gray-800 border-gray-300 dark:border-gray-600 text-gray-700 dark:text-gray-200 hover:bg-gray-50 dark:hover:bg-gray-700'
              }`}
            >
              <span>Filters</span>
              {hasActiveDrawerFilters && (
                <span
                  aria-label="Active filters"
                  className="h-2 w-2 rounded-full bg-blue-600 dark:bg-blue-400"
                />
              )}
            </button>
          </div>

          {/* Row 2: Activity type pills directly below Search + Filters */}
          <div
            role="group"
            aria-label="Activity type"
            className="flex flex-wrap items-center gap-1.5"
          >
            {typeOptions.map((opt) => {
              const active = (opt.value ?? null) === (query.activity_type ?? null);
              return (
                <button
                  key={opt.label}
                  type="button"
                  aria-pressed={active}
                  onClick={() =>
                    setQuery((q) => ({ ...q, activity_type: opt.value ?? null }))
                  }
                  className={`px-3 py-1 rounded-full text-xs font-medium whitespace-nowrap transition-colors border focus:outline-none focus:ring-2 focus:ring-blue-500 ${
                    active
                      ? 'bg-blue-600 border-blue-600 text-white'
                      : 'bg-white dark:bg-gray-800 border-gray-300 dark:border-gray-600 text-gray-700 dark:text-gray-200 hover:bg-gray-100 dark:hover:bg-gray-700'
                  }`}
                >
                  {opt.label}
                </button>
              );
            })}
          </div>

          {/* Collapsible Filters drawer */}
          {filtersOpen && (
            <div
              id="lb-filters-drawer"
              className="rounded-md border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-3 space-y-3"
            >
              <div className={isDesktop ? 'grid grid-cols-[1fr_1fr_auto] gap-3 items-end' : 'space-y-3'}>
                <div>
                  <span className="block text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">
                    Kind
                  </span>
                  <ToggleGroup
                    label="Course or segment kind"
                    value={query.kind}
                    options={KIND_OPTIONS}
                    onChange={(v) => setQuery((q) => ({ ...q, kind: v as SegmentKindFilter }))}
                  />
                </div>
                <div>
                  <label
                    htmlFor="lb-min-dist"
                    className="block text-xs font-medium text-gray-500 dark:text-gray-400 mb-1"
                  >
                    Min Distance (mi)
                  </label>
                  <MinDistanceStepper
                    value={query.min_distance}
                    inputCls={inputCls}
                    onChange={(v) => setQuery((q) => ({ ...q, min_distance: v }))}
                  />
                </div>
                <div className="flex justify-end">
                  <button type="button" onClick={handleReset} className={secondaryBtn}>
                    Reset
                  </button>
                </div>
              </div>
            </div>
          )}

          {/* Row 3: Sort chips + count */}
          <div className="flex items-center justify-between gap-2 min-w-0">
            <div
              role="group"
              aria-label="Sort results"
              className="flex flex-wrap items-center gap-1.5"
            >
              {SORT_OPTIONS.map((opt) => {
                const active = sort.key === opt.key;
                return (
                  <button
                    key={opt.key}
                    type="button"
                    aria-pressed={active}
                    onClick={() => handleSort(opt.key)}
                    className={`inline-flex items-center gap-1 px-2.5 py-1 rounded-md text-xs font-medium whitespace-nowrap transition-colors border focus:outline-none focus:ring-2 focus:ring-blue-500 ${
                      active
                        ? 'bg-gray-900 dark:bg-gray-100 border-gray-900 dark:border-gray-100 text-white dark:text-gray-900'
                        : 'bg-white dark:bg-gray-800 border-gray-300 dark:border-gray-600 text-gray-600 dark:text-gray-300 hover:bg-gray-100 dark:hover:bg-gray-700'
                    }`}
                  >
                    <span>{opt.label}</span>
                    {active && (
                      <span aria-hidden="true" className="text-[10px]">
                        {sort.dir === 'desc' ? '↓' : '↑'}
                      </span>
                    )}
                  </button>
                );
              })}
            </div>
            {!loading && !error && hasSearched && (
              <span className="shrink-0 text-xs text-gray-500 dark:text-gray-400 tabular-nums">
                {rows.length}
              </span>
            )}
          </div>
        </div>
      )}

      {!focusMode && loading && (
        <div className="bg-white dark:bg-gray-800 border border-gray-200 dark:border-gray-700 rounded-md p-6 text-center">
          <p className="text-sm text-gray-500 dark:text-gray-400">Loading segments...</p>
        </div>
      )}

      {!focusMode && error && !loading && (
        <div className="bg-red-50 dark:bg-red-900/20 border border-red-200 dark:border-red-800 rounded-md p-4">
          <p className="text-sm font-medium text-red-800 dark:text-red-200">Error loading segments</p>
          <p className="mt-1 text-sm text-red-700 dark:text-red-300">{error}</p>
        </div>
      )}

      {!focusMode && !loading && !error && hasSearched && rows.length === 0 && (
        <div className="bg-white dark:bg-gray-800 border border-gray-200 dark:border-gray-700 rounded-md p-6 text-center">
          <p className="text-sm text-gray-500 dark:text-gray-400">No segments match the current filters.</p>
          <p className="text-xs text-gray-400 dark:text-gray-500 mt-1">Adjust the filters above.</p>
        </div>
      )}

      {!focusMode && !loading && !error && rows.length > 0 && (
        <ul
          aria-label="Matching courses and segments"
          className="bg-white dark:bg-gray-800 border border-gray-200 dark:border-gray-700 rounded-md divide-y divide-gray-100 dark:divide-gray-700 overflow-hidden"
        >
          {sortedRows.map((row) => {
            const sel = selectedId === row.segment_id;
            const elevDisplay =
              row.elevation_gain != null ? `↑ ${Math.round(row.elevation_gain)} m` : '—';
            const effortLabel =
              row.matched_activity_count === 1
                ? '1 effort'
                : `${row.matched_activity_count} efforts`;
            return (
              <li key={row.segment_id}>
                <button
                  type="button"
                  onClick={() => handleSelect(row.segment_id)}
                  className={`w-full text-left px-3 py-2.5 transition-colors focus:outline-none focus:ring-2 focus:ring-inset focus:ring-blue-500 ${
                    sel
                      ? 'bg-blue-50 dark:bg-blue-900/20'
                      : 'hover:bg-gray-50 dark:hover:bg-gray-700/50'
                  }`}
                >
                  {/* Line 1: ellipsis-truncated name + short single-line date */}
                  <div className="flex items-baseline justify-between gap-3 min-w-0">
                    <span className="min-w-0 flex-1 truncate text-sm font-medium text-gray-900 dark:text-white">
                      {row.segment_name}
                    </span>
                    <span className="shrink-0 whitespace-nowrap text-xs text-gray-500 dark:text-gray-400 tabular-nums">
                      {formatDate(row.last_effort)}
                    </span>
                  </div>
                  {/* Line 2: aligned distance, green elevation gain in meters, effort count */}
                  <div className="mt-1 grid grid-cols-3 items-center gap-2 text-xs tabular-nums">
                    <span className="text-gray-600 dark:text-gray-300">
                      {row.distance_mi.toFixed(1)} mi
                    </span>
                    <span
                      className={
                        row.elevation_gain != null
                          ? 'text-center font-medium text-emerald-600 dark:text-emerald-400'
                          : 'text-center text-gray-400 dark:text-gray-500'
                      }
                    >
                      {elevDisplay}
                    </span>
                    <span className="text-right text-gray-500 dark:text-gray-400">
                      {effortLabel}
                    </span>
                  </div>
                </button>
              </li>
            );
          })}
        </ul>
      )}

      {/* Focus view: drilled-in segment/course report with embedded race launcher. */}
      {selectedRow && (
        <SegmentReportView
          segmentId={selectedRow.segment_id}
          segmentName={selectedRow.segment_name}
          onClose={clearSelectedSegment}
        />
      )}
    </div>
  );
}


