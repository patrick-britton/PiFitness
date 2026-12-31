/**
 * DbHealthTile — Conditional home database health icon tile.
 *
 * Fetches the latest health check per check_name via useHealthChecks(), hides
 * itself when overall status is "ok", renders a status-colored database icon
 * for warn/critical/unknown, and opens a compact drill-down modal showing the
 * passing count and each check's status and message.
 */

'use client';

import { useState } from 'react';
import StorageIcon from '@mui/icons-material/Storage';
import CloseIcon from '@mui/icons-material/Close';
import { useHealthChecks } from '@/hooks/useHome';

function formatTimestamp(ts?: string | null): string {
  if (!ts) return 'Unknown time';
  const parsed = new Date(ts);
  if (Number.isNaN(parsed.getTime())) return ts;
  return parsed.toLocaleString();
}

const OVERALL_STYLES = {
  warn: {
    container:
      'bg-yellow-50 dark:bg-yellow-900/20 border-yellow-300 dark:border-yellow-700 hover:bg-yellow-100/70 dark:hover:bg-yellow-900/30',
    icon: 'text-yellow-500 dark:text-yellow-400',
    label: 'text-yellow-900 dark:text-yellow-200',
    text: 'Warning',
  },
  critical: {
    container:
      'bg-red-50 dark:bg-red-900/20 border-red-300 dark:border-red-800 hover:bg-red-100/70 dark:hover:bg-red-900/30',
    icon: 'text-red-600 dark:text-red-400',
    label: 'text-red-900 dark:text-red-200',
    text: 'Critical',
  },
  unknown: {
    container:
      'bg-gray-100 dark:bg-gray-800/60 border-gray-300 dark:border-gray-600 hover:bg-gray-200/70 dark:hover:bg-gray-800',
    icon: 'text-black dark:text-gray-200',
    label: 'text-gray-900 dark:text-gray-100',
    text: 'Unknown',
  },
} as const;

const STATUS_BADGE: Record<string, string> = {
  ok: 'bg-green-100 text-green-800 dark:bg-green-900/40 dark:text-green-200',
  warn: 'bg-yellow-100 text-yellow-900 dark:bg-yellow-900/40 dark:text-yellow-200',
  critical: 'bg-red-100 text-red-800 dark:bg-red-900/40 dark:text-red-200',
};

export default function DbHealthTile() {
  const { data } = useHealthChecks();
  const [open, setOpen] = useState(false);

  if (!data || data.overall === 'ok') return null;

  const overallKey =
    data.overall === 'warn' || data.overall === 'critical' ? data.overall : 'unknown';
  const style = OVERALL_STYLES[overallKey];

  return (
    <>
      <button
        type="button"
        onClick={() => setOpen(true)}
        aria-label={`Database health: ${style.text}`}
        className={`w-full text-left rounded-md border px-3 py-2.5 flex items-center gap-2 transition-colors ${style.container}`}
      >
        <StorageIcon className={`shrink-0 ${style.icon}`} fontSize="small" />
        <span className={`text-sm font-medium truncate ${style.label}`}>
          DB Health: {style.text}
        </span>
      </button>

      {open && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-3"
          role="dialog"
          aria-modal="true"
          aria-label="Database health checks"
          onClick={() => setOpen(false)}
        >
          <div
            className="w-full max-w-md max-h-[85vh] overflow-hidden rounded-lg bg-white dark:bg-gray-900 border border-gray-200 dark:border-gray-700 shadow-lg flex flex-col"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between px-4 py-3 border-b border-gray-200 dark:border-gray-700">
              <div className="flex items-center gap-2">
                <StorageIcon className={style.icon} fontSize="small" />
                <h2 className="text-sm font-semibold text-gray-900 dark:text-gray-100">
                  DB Health ({data.passing_count}/{data.total_count} passing)
                </h2>
              </div>
              <button
                type="button"
                aria-label="Close database health dialog"
                onClick={() => setOpen(false)}
                className="p-1 rounded hover:bg-gray-100 dark:hover:bg-gray-800 text-gray-600 dark:text-gray-300"
              >
                <CloseIcon fontSize="small" />
              </button>
            </div>

            <div className="overflow-y-auto p-3 space-y-2">
              {data.checks.length === 0 ? (
                <p className="text-xs text-gray-600 dark:text-gray-400 px-1 py-2">
                  No health check results recorded yet.
                </p>
              ) : (
                data.checks.map((check) => {
                  const badgeClass =
                    STATUS_BADGE[check.status.toLowerCase()] ??
                    'bg-gray-100 text-gray-800 dark:bg-gray-800 dark:text-gray-200';
                  return (
                    <div
                      key={check.check_id ?? check.check_name}
                      className="rounded-md border border-gray-200 dark:border-gray-700 bg-gray-50/70 dark:bg-gray-800/40 p-3 text-xs space-y-1"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-semibold text-gray-900 dark:text-gray-100 break-words">
                          {check.check_name}
                        </span>
                        <span className={`shrink-0 rounded-full px-2 py-0.5 font-medium uppercase text-[10px] ${badgeClass}`}>
                          {check.status}
                        </span>
                      </div>
                      {check.value !== null && check.value !== undefined && (
                        <div className="text-gray-700 dark:text-gray-300">
                          Value: <span className="font-mono">{String(check.value)}</span>
                        </div>
                      )}
                      {check.message && (
                        <div className="text-gray-600 dark:text-gray-300 break-words">
                          {check.message}
                        </div>
                      )}
                      <div className="text-[11px] text-gray-500 dark:text-gray-400">
                        {formatTimestamp(check.check_time_utc)}
                      </div>
                    </div>
                  );
                })
              )}
            </div>
          </div>
        </div>
      )}
    </>
  );
}
