---
feature-id: feat-recent-activity-unified-compare
title: Recent Activity: Unified Comparison Screen
category: Enhancement
created: 2026-12-21
---

# Feature: Recent Activity: Unified Comparison Screen

## 1. Problem
- Judging how a run compares with my prior attempt and my best attempts currently means visiting several places. The Recent screen only compares segment times. The Leaders screen splits stats into five types (Basic, Advanced, Environment, Fitness, Recovery) behind dropdowns, on top of four baseline presets and a range selector. Seeing one run's full picture takes many taps. This affects me, the athlete, every time I review a run.
- The comparison visuals on Leaders are hard to trust. Each bar uses its own hidden scale, so a small cadence change can look as big as a large weight change. Unchanged values show up red. Some fields (Load %, Altitude acclimation) look stuck at the same value on every run. The word "Rank" means different things on different views. Gap appears twice on some cards.
- There is no quick read of whether a run was fast, whether I am fitter, and whether I was efficient, and no per-mile view of where the time went.

## 2. What Good Looks Like
- B1: Opening a run on the Recent screen shows everything about it on one scrolling page. I never need a dropdown or type switcher to see a stat that exists on the Leaders screen.
- B2: The top of the page names the course, shows the date and time, lets me step to the previous or next run and refresh, and shows three quick verdicts: how I did against my prior attempt, against my best, and my rank on the course.
- B3: Four headline tiles (Time, Pace, Avg HR, VO2 max) each show the value plus the change against my prior attempt and against my best. A small route map sits beside them when the run has GPS.
- B4: I can pick which baseline to compare against (Prior, Best of cycle, Best of last 365, Best ever). Changing it updates the comparison sections in place, with no navigation and no reload.
- B5: A Speed, Fitness, Efficiency card gives a one-glance read of the run, with a one-line plain-language summary (for example, fitter than last time but still off my best speed).
- B6: A scorecard of centered bars compares this run with the chosen baseline across pace, efficiency, heart rate, cadence, stride, ground contact time and weight. Metrics with different units are comparable at a glance, and each row still shows its true value and change.
- B7: A segments section shows the whole-course result, then each sub-segment with its rank, how much time I gained or lost against my prior attempt, and the gap to my best.
- B8: An all-metrics section lists every stat from the five Leaders types, grouped (Performance, Running form, Conditions, Fitness and body, Load and recovery). Each shows this run, the change vs Prior, and the change vs Best.
- B9: Colors mean the same thing everywhere. Blue is better, orange is worse. Tiny or unchanged differences are neutral gray. Missing data shows a dash, and a sensor with no reading shows "n/a". Every number has its unit.
- B10: A heart rate and elevation chart shows this run with the baseline run overlaid, lined up by distance rather than time.
- B11: An effort distribution chart plots average heart rate against total time for past runs, with this run highlighted. I can tap a point to see which run it is.
- B12: Mile splits sit at the bottom of the page: pace and heart rate per mile, the fastest and slowest mile highlighted, and each mile compared with the same mile in the Prior and Best runs.
- B13: Every chart scales sensibly. Small noise never looks like a big change, and a real change is never flattened, whatever the metric or its units.
- B14: The known glitches from the current screens are gone: duplicate Gap, ambiguous Rank labels, red on unchanged values, and the stuck Load % and Altitude values (either fixed at the source or shown as a dash).
- B15: Unusual runs behave gracefully. A first attempt has no comparison UI, a run with no GPS hides the map and segments, and any missing value shows a dash instead of a broken chart.

## 3. Out of Scope
- Removing or redesigning the existing Leaders screen, or the Predict, Segments, Process and Cycles screens. The old Recent and Leaders views stay available.
- Changes to the bottom navigation.
- Multi-run trend analysis, forecasting, or coaching text.
- Logging new inputs (shoes, notes, perceived effort).
- Database schema changes or migrations. Propose them as open questions instead of making them.
- A single combined "performance score". The three-part Speed, Fitness, Efficiency card is the whole scope here.

## 4. Known Context (optional)
- The visual wireframe (Layout C) is attached separately as C:\Users\rickb\vsProjects\PiFitness\.features\design_reference\recent_activity.png -- as are images for the rank medals and an activity search screen that must appear when the magnifying glass is clicked. The detailed behavior, metric rules, formulas and chart scaling rules are in `design-ref-recent-activity-unified-compare.md`. Where the wireframe and the design reference disagree, the design reference wins.
- All numbers in the wireframe come from one run (19 Dec 2026, course=Beeler Summit) and are illustrative. Every value on the real screen must come from the database.
- Data comes from Garmin into Postgres. Stats from the five Leaders types already exist per run. Likely gaps: per-mile laps, per-second heart rate and elevation for baseline runs, and fitness or body values for older baseline runs.
- The wireframe has no heart rate and elevation chart. It is included here (B10) because the current Recent screen has one. Its position is described in the design reference.
- The wireframe shows the mile rows empty because I had no lap data to work from.
- Per mile splits should be calculated from activity_details_distance.
- When processing an activity for the first time -- or updating the leaderboard as new efforts are made -- that is when the heavy data processing lifting should be done. These tasks should be updated to pre-generate the data needed for this visualization to optimize both backend and frontend/rendering performance.


## 5. Open Questions (optional)


