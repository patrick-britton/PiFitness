/**
 * QuickLogTile — Home screen food quick-log tile.
 *
 * Preserves the Coffee and Smoothie one-tap quick-log buttons and adds a `+`
 * button that opens the existing standalone AddEntry component directly on `/`
 * without modifying `/food` or Diary.tsx.
 */

'use client';

import { useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import AddIcon from '@mui/icons-material/Add';
import CloseIcon from '@mui/icons-material/Close';
import { API } from '@/lib/api-client';
import { QUICK_LOG_BUTTONS, toLogEntryRequest } from '@/lib/types/home-contract';
import { homeKeys } from '@/hooks/useHome';
import AddEntry from '@/app/food/components/AddEntry';

export default function QuickLogTile() {
  const queryClient = useQueryClient();
  const [confirmMsg, setConfirmMsg] = useState<string | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [addOpen, setAddOpen] = useState(false);

  const showConfirm = (message: string) => {
    setErrorMsg(null);
    setConfirmMsg(message);
    window.setTimeout(() => setConfirmMsg(null), 3000);
  };

  const handleQuickLog = (button: (typeof QUICK_LOG_BUTTONS)[number]) => {
    const request = toLogEntryRequest(button);
    API.food
      .logEntry(request)
      .then(() => {
        showConfirm(`Logged ${button.label}`);
        queryClient.invalidateQueries({ queryKey: homeKeys.calorieDeficit() });
      })
      .catch((err) => {
        console.error(err);
        setErrorMsg(`Failed to log ${button.label}`);
      });
  };

  const handleAddDone = () => {
    setAddOpen(false);
    queryClient.invalidateQueries({ queryKey: homeKeys.calorieDeficit() });
  };

  return (
    <>
      <div className="rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-900 px-4 py-3 shadow-sm">
        <div className="flex items-center justify-between gap-2 mb-2.5">
          <span className="text-xs font-medium text-gray-500 dark:text-gray-400">
            Quick Log
          </span>
          {confirmMsg && (
            <span className="text-xs font-medium text-green-700 dark:text-green-400">
              {confirmMsg}
            </span>
          )}
          {errorMsg && (
            <span className="text-xs font-medium text-red-600 dark:text-red-400">
              {errorMsg}
            </span>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {QUICK_LOG_BUTTONS.map((button) => (
            <button
              key={button.id}
              type="button"
              onClick={() => handleQuickLog(button)}
              className="flex-1 min-w-[100px] px-4 py-2 bg-blue-600 text-white text-sm font-medium rounded-md hover:bg-blue-700 transition-colors"
            >
              {button.label}
            </button>
          ))}

          <button
            type="button"
            aria-label="Add food entry"
            onClick={() => setAddOpen(true)}
            className="inline-flex items-center justify-center w-10 h-9 rounded-md bg-blue-600 text-white hover:bg-blue-700 transition-colors shrink-0"
          >
            <AddIcon fontSize="small" />
          </button>
        </div>
      </div>

      {addOpen && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-3"
          role="dialog"
          aria-modal="true"
          aria-label="Add food entry"
          onClick={() => setAddOpen(false)}
        >
          <div
            className="w-full max-w-lg max-h-[90vh] overflow-y-auto rounded-lg bg-white dark:bg-gray-900 border border-gray-200 dark:border-gray-700 shadow-lg p-3"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-2 mb-2 border-b border-gray-200 dark:border-gray-700">
              <h2 className="text-sm font-semibold text-gray-900 dark:text-gray-100">
                Add Food Entry
              </h2>
              <button
                type="button"
                aria-label="Close add food entry"
                onClick={() => setAddOpen(false)}
                className="p-1 rounded hover:bg-gray-100 dark:hover:bg-gray-800 text-gray-600 dark:text-gray-300"
              >
                <CloseIcon fontSize="small" />
              </button>
            </div>
            <AddEntry onDone={handleAddDone} />
          </div>
        </div>
      )}
    </>
  );
}
