'use client';

import React, { useCallback, useEffect, useState } from 'react';
import { API } from '@/lib/api-client';

export interface CourseMatchCandidate {
  segment_id: number;
  segment_name: string;
  course_distance_m: number;
  activity_distance_m: number;
  hausdorff_m: number;
  start_dist_m: number;
  end_dist_m: number;
}

export interface CourseMatchModalProps {
  /** Whether the modal is visible. */
  open: boolean;
  /** Activity ID to rematch. */
  activityId: number | null;
  /** Close the modal without further action. */
  onClose: () => void;
  /** Called after the user confirms a match so the report can reload. */
  onMatched: (segmentName: string) => void;
}

const METERS_PER_MILE = 1609.344;

/**
 * Confirmation modal displaying the closest unmatched course for an activity
 * so the user can confirm or reject the match.
 */
export function CourseMatchModal({
  open,
  activityId,
  onClose,
  onMatched,
}: CourseMatchModalProps): React.JSX.Element | null {
  const [loading, setLoading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [candidate, setCandidate] = useState<CourseMatchCandidate | null>(null);
  const [noMore, setNoMore] = useState(false);

  const loadCandidate = useCallback(async (aid: number) => {
    setLoading(true);
    setError(null);
    setNoMore(false);
    try {
      const res = await API.activities.getCourseMatchCandidate(aid);
      if (res.found && res.candidate) {
        setCandidate(res.candidate);
      } else {
        setCandidate(null);
        setNoMore(true);
      }
    } catch (err) {
      setCandidate(null);
      setError(err instanceof Error ? err.message : 'Failed to look up closest course.');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (open && activityId != null) {
      void loadCandidate(activityId);
    }
  }, [open, activityId, loadCandidate]);

  const handleRespond = async (approved: boolean) => {
    if (activityId == null || !candidate) return;
    setSubmitting(true);
    setError(null);
    try {
      const res = await API.activities.respondCourseMatch(
        activityId,
        candidate.segment_id,
        approved,
      );
      if (approved) {
        onMatched(res.segment_name);
        onClose();
      } else {
        await loadCandidate(activityId);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to update course match.');
    } finally {
      setSubmitting(false);
    }
  };

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4"
      role="dialog"
      aria-modal="true"
      aria-label="Confirm course match"
      onClick={(e) => {
        if (e.target === e.currentTarget && !submitting) onClose();
      }}
    >
      <div className="w-full max-w-md rounded-2xl border border-[#2c3a55] bg-[#1c2740] p-4 text-[#e8edf5] shadow-xl">
        <div className="flex items-start justify-between gap-3">
          <h2 className="text-base font-bold">Match activity to course</h2>
          <button
            type="button"
            onClick={onClose}
            disabled={submitting}
            aria-label="Close modal"
            className="flex h-8 w-8 items-center justify-center rounded-lg text-[#a9b8cf] hover:bg-[#26334f] disabled:opacity-40"
          >
            ×
          </button>
        </div>

        <div className="mt-3">
          {loading ? (
            <p className="py-6 text-center text-sm text-[#a9b8cf]">
              Searching for closest course…
            </p>
          ) : error ? (
            <p className="rounded-xl border border-[#ff9f5a]/40 bg-[#26334f] p-3 text-sm text-[#ff9f5a]">
              {error}
            </p>
          ) : noMore || !candidate ? (
            <div className="py-4 text-center">
              <p className="text-sm text-[#c5d0e2]">
                No unmatched course candidates found within distance tolerance.
              </p>
              <button
                type="button"
                onClick={onClose}
                className="mt-4 min-h-[42px] rounded-xl bg-[#26334f] px-4 text-sm font-semibold text-[#e8edf5] hover:bg-[#314c78]"
              >
                Close
              </button>
            </div>
          ) : (
            <div className="flex flex-col gap-3">
              <div className="rounded-xl border border-[#2c3a55] bg-[#26334f] p-3">
                <div className="text-xs font-medium text-[#a9b8cf]">Closest match</div>
                <div className="mt-0.5 text-lg font-bold text-[#e8edf5]">
                  {candidate.segment_name}
                </div>
                <dl className="mt-2.5 grid grid-cols-2 gap-2 text-xs tabular-nums">
                  <div>
                    <dt className="text-[#7f8fa8]">Distance</dt>
                    <dd className="font-semibold text-[#e8edf5]">
                      {(candidate.activity_distance_m / METERS_PER_MILE).toFixed(2)} mi vs{' '}
                      {(candidate.course_distance_m / METERS_PER_MILE).toFixed(2)} mi
                    </dd>
                  </div>
                  <div>
                    <dt className="text-[#7f8fa8]">Max route offset</dt>
                    <dd
                      className="font-semibold"
                      style={{
                        color: candidate.hausdorff_m <= 60 ? '#6cb2ff' : '#ff9f5a',
                      }}
                    >
                      {Math.round(candidate.hausdorff_m)} m
                    </dd>
                  </div>
                  <div>
                    <dt className="text-[#7f8fa8]">Start offset</dt>
                    <dd className="font-semibold text-[#e8edf5]">
                      {Math.round(candidate.start_dist_m)} m
                    </dd>
                  </div>
                  <div>
                    <dt className="text-[#7f8fa8]">End offset</dt>
                    <dd className="font-semibold text-[#e8edf5]">
                      {Math.round(candidate.end_dist_m)} m
                    </dd>
                  </div>
                </dl>
              </div>

              <div className="flex items-center justify-end gap-2">
                <button
                  type="button"
                  onClick={onClose}
                  disabled={submitting}
                  className="min-h-[42px] rounded-xl border border-[#2c3a55] bg-transparent px-3.5 text-xs font-semibold text-[#a9b8cf] hover:bg-[#26334f] disabled:opacity-40"
                >
                  Cancel
                </button>
                <button
                  type="button"
                  onClick={() => void handleRespond(false)}
                  disabled={submitting}
                  className="min-h-[42px] rounded-xl border border-[#ff9f5a]/40 bg-[#26334f] px-3.5 text-xs font-semibold text-[#ff9f5a] hover:bg-[#314c78] disabled:opacity-40"
                >
                  Not a match
                </button>
                <button
                  type="button"
                  onClick={() => void handleRespond(true)}
                  disabled={submitting}
                  className="min-h-[42px] rounded-xl bg-[#2f6df6] px-4 text-xs font-semibold text-white hover:bg-[#255ad1] disabled:opacity-40"
                >
                  {submitting ? 'Saving…' : 'Confirm match'}
                </button>
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
