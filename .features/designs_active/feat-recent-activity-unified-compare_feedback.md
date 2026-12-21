# UAT Feedback

**Feature:** feat-recent-activity-unified-compare  (Recent Activity: Unified Comparison Screen)

**Exported:** 2026-12-21T21:44:46

| AC | Result | Notes |
|---|---|---|
| AC-1 | Pass |  |
| AC-2 | Pass |  |
| AC-3 | Pass |  |
| AC-4 | Pass |  |
| AC-5 | Pass |  |
| AC-6 | Pass |  |
| AC-7 | Fail | The bars on the scorecard need their extents defined to the max range of data. For example, on activity_id 24893961559, this was 39 seconds slower than prior and 2:06 slower than the best all-time --- but only a tiny bar is displayed. App should calculate what the minimum value recorded was, as well as the max value (which is 16:31 vs 20:08 -- a ~3.5 minute range. So whether displaying 39 seconds or 2:06, it should take up a corresponding about of space on either side. The same goes for ALL metrics (except elevation gain, which should be removed from the scorecard).  This also fails because the bars in the scorecard (and the segments) should be squared off on the end that touches the chart midpoint -- only rounded on the outstanding end. |
| AC-8 | Pass |  |
| AC-9 | Pass |  |
| AC-10 | Fail | Sleep and awake hours show as decimals, and should be h:mm format. These are also inappropriately gray -- higher acute load is worse, higher load % is worse, lower sleep is worse, awake hours can remain gray. |
| AC-11 | Pass | This was removed. |
| AC-12 | Pass |  |
| AC-13 | Pass |  |
| AC-14 | Fail | Primarily noted in ac7 regarding axis ranges. |
| AC-15 | Pass |  |
| AC-16 | Pass |  |

Summary: 16 of 16 checked (13 pass, 3 fail, 0 pending)
