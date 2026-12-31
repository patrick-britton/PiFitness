/**
 * FailingTasksTile — Conditional home indicator for active task failures.
 *
 * Reads the shared task summary query, hides itself when there are no active
 * failures, and opens a compact drill-down modal listing each failing task's
 * failure count, timestamp, and latest error message.
 */

'use client';

import { useState } from 'react';
import WarningAmberIcon from '@mui/icons-material/WarningAmber';
import CloseIcon from '@mui/icons-material/Close';
import { useTaskSummaryChart } from '@/hooks/useAdmin';

interface TaskSummaryRow {
  task_id?: number;
  task_name?: string;
  consecutive_failures?: number;
  is_active_failure?: boolean;
  last_failed_utc?: string | null;
  last_failure_message?: string | null;
}

function formatTimestamp(ts?: string | null): string {
  if (!ts) return 'Unknown time';
  const parsed = new Date(ts);
  if (Number.isNaN(parsed.getTime())) return ts;
  return parsed.toLocaleString();
}

export default function FailingTasksTile() {
  const { data } = useTaskSummaryChart();
  const [open, setOpen] = useState(false);

  const rows: TaskSummaryRow[] = Array.isArray(data?.data) ? data.data : [];
  const failing = rows.filter((row) => row.is_active_failure === true);

  if (failing.length === 0) return null;

  return (
    <>
      <button
        type="button"
        onClick={() => setOpen(true)}
        className="w-full text-left rounded-md bg-red-50 dark:bg-red-900/20 border border-red-200 dark:border-red-800 px-3 py-2.5 flex items-center gap-2 hover:bg-red-100/70 dark:hover:bg-red-900/30 transition-colors"
      >
        <WarningAmberIcon className="text-red-600 dark:text-red-400 shrink-0" fontSize="small" />
        <span className="text-sm font-medium text-red-800 dark:text-red-200 truncate">
          {failing.length} failing {failing.length === 1 ? 'task' : 'tasks'}
        </span>
      </button>

      {open && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-3"
          role="dialog"
          aria-modal="true"
          aria-label="Failing tasks details"
          onClick={() => setOpen(false)}
        >
          <div
            className="w-full max-w-md max-h-[85vh] overflow-hidden rounded-lg bg-white dark:bg-gray-900 border border-gray-200 dark:border-gray-700 shadow-lg flex flex-col"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between px-4 py-3 border-b border-gray-200 dark:border-gray-700">
              <h2 className="text-sm font-semibold text-gray-900 dark:text-gray-100">
                Failing Tasks ({failing.length})
              </h2>
              <button
                type="button"
                aria-label="Close failing tasks dialog"
                onClick={() => setOpen(false)}
                className="p-1 rounded hover:bg-gray-100 dark:hover:bg-gray-800 text-gray-600 dark:text-gray-300"
              >
                <CloseIcon fontSize="small" />
              </button>
            </div>

            <div className="overflow-y-auto p-3 space-y-2">
              {failing.map((task, idx) => (
                <div
                  key={task.task_id ?? task.task_name ?? idx}
                  className="rounded-md border border-red-200 dark:border-red-900/60 bg-red-50/50 dark:bg-red-950/20 p-3 text-xs space-y-1"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold text-gray-900 dark:text-gray-100 break-words">
                      {task.task_name || `Task #${task.task_id ?? idx}`}
                    </span>
                    <span className="shrink-0 rounded-full bg-red-100 dark:bg-red-900/50 px-2 py-0.5 font-medium text-red-800 dark:text-red-200">
                      {task.consecutive_failures ?? 0}x
                    </span>
                  </div>
                  <div className="text-gray-600 dark:text-gray-400">
                    Last failed: {formatTimestamp(task.last_failed_utc)}
                  </div>
                  {task.last_failure_message && (
                    <pre className="whitespace-pre-wrap break-words rounded bg-white/70 dark:bg-gray-950/50 p-2 text-[11px] text-red-900 dark:text-red-200 border border-red-100 dark:border-red-900/40">
                      {task.last_failure_message}
                    </pre>
                  )}
                </div>
              ))}
            </div>
          </div>
        </div>
      )}
    </>
  );
}
