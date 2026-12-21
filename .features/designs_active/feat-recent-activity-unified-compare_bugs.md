# Known Issues / Bugs - feat-recent-activity-unified-compare


### BUG-1 — Scorecard bar axis scaling, remove elevation gain, and square inner bar ends
- **AC:** AC-7
- **Symptom:** The bars on the scorecard need their extents defined to the max range of data. For example, on activity_id 24893961559, this was 39 seconds slower than prior and 2:06 slower than the best all-time --- but only a tiny bar is displayed. App should calculate what the minimum value recorded was, as well as the max value (which is 16:31 vs 20:08 -- a ~3.5 minute range. So whether displaying 39 seconds or 2:06, it should take up a corresponding about of space on either side. The same goes for ALL metrics (except elevation gain, which should be removed from the scorecard). This also fails because the bars in the scorecard (and the segments) should be squared off on the end that touches the chart midpoint -- only rounded on the outstanding end.
- **Root cause:** Scorecard normalized deltas by MAD/percent against a single shared cap across all metrics, causing small bars for large native deltas; elevation_gain_ft was included in ScorecardCard; bar divs used rounded-sm on all four corners instead of squaring the midpoint edge.
- **Fix:** Scaled each scorecard metric bar proportionally to its recorded min-max range across history, current, and baseline; excluded elevation_gain_ft from ScorecardCard; applied rounded-r-sm / rounded-l-sm so the midpoint end is square; files: frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx
- **Status:** in-review
- **Since:** 2026-12-21T13:50:08

### BUG-2 — Sleep/awake h:mm format and recovery/load delta polarity
- **AC:** AC-10
- **Symptom:** Sleep and awake hours show as decimals, and should be h:mm format. These are also inappropriately gray -- higher acute load is worse, higher load % is worse, lower sleep is worse, awake hours can remain gray.
- **Root cause:** sleep_hours and awake_hours used format dec2 with unit hrs instead of h:mm; training_load_acute, training_load_pct, and sleep_hours had betterWhen set to none so deltas rendered gray.
- **Fix:** Added hours_hm format and formatHoursHM helper for sleep_hours and awake_hours (unit ''); set betterWhen to lower for training_load_acute and training_load_pct (neutralBand 2) and higher for sleep_hours (neutralBand 0.1), keeping awake_hours as none; files: frontend/pifitness/src/lib/comparison-metrics.ts
- **Status:** in-review
- **Since:** 2026-12-21T13:50:08

### BUG-3 — Segment diverging bar axis scaling
- **AC:** AC-14
- **Symptom:** Primarily noted in ac7 regarding axis ranges.
- **Root cause:** SegmentsCard used divergingCap with nice-number rounding up on prior_delta_s only, inflating the bar axis beyond the segment data extent, and rounded all four bar corners.
- **Fix:** Scaled SegmentsCard bars to the actual max absolute delta across prior_delta_s and best_delta_s (floor 10s) and squared off the midpoint edge using rounded-l-sm / rounded-r-sm; files: frontend/pifitness/src/app/activities/recent-activity/components/ComparisonCards.tsx
- **Status:** in-review
- **Since:** 2026-12-21T13:50:08
