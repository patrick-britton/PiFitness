# Design Reference: Recent Activity, Unified Comparison Screen (Layout C)

Companion to `feat-recent-activity-unified-compare.md`. The wireframe is attached separately. If the wireframe and this document disagree, this document wins.

All numbers in the wireframe are illustrative. Every displayed value must come from the database. Never copy a wireframe number.

## 1. Principles
1. One scrolling page, no type dropdowns. Everything the Leaders screen can show is reachable by scrolling.
2. One baseline at a time for the comparison visuals. The baseline chips choose it.
3. Color carries direction, never magnitude. Blue is better, orange is worse, gray is neutral. The sign (a true minus, "−") is always shown too, so color is never the only signal.
4. Every chart declares what it claims (magnitude, position, or change) and is scaled for that claim (section 6).
5. Never fabricate data. Null shows "–". A metric the device did not record for that run shows "n/a". Never zero-fill.

## 2. Screen Structure (top to bottom)
The bottom navigation stays as is, with Recent active.

1. **Header.** Course or segment name, date and time, previous and next activity buttons, refresh button.
2. **Verdict pills.** "▼ 1:14 vs Prior" (blue when faster), "▲ 7:09 vs Best" (orange when slower), and "Rank 5 of 12" (neutral, segment rank on the course). Pill color follows the direction rules in section 3.
3. **Hero card.** Route map thumbnail on the left (hidden with no GPS). On the right, a 2×2 grid of tiles: Time, Pace per mile, Avg HR, VO2 max. Each tile shows the value and two small deltas, "P" (vs Prior) and "B" (vs Best), with "–" when unknown.
4. **Baseline chips.** Prior, Best cycle, Best 365, Best ever. Single select, default Best ever. They drive sections 5, 6 and 7. The hero tiles, segments card, all-metrics tables and mile splits always show both Prior and Best, independent of the chip.
5. **Heart rate and elevation chart.** (Not in the wireframe, see section 9.) This run's heart rate over an elevation profile, with the selected baseline's heart rate as a faint dashed overlay. Median and max reference lines for this run.
6. **Speed, Fitness, Efficiency card.** Three tiles plus a one-line summary (formulas in section 4).
   - Speed: percentage of the baseline's speed, with a progress bar.
   - Fitness: VO2 max and resting HR with their change vs the selected baseline run.
   - Efficiency: percentage of the baseline's speed per heartbeat, with a progress bar and the raw efficiency factor in the caption.
7. **Scorecard.** Centered (diverging) bars for Pace, Efficiency, Avg HR, Cadence, Stride, GCT and Weight, against the selected baseline. Each row shows its true native change on the right (for example "+1:27 · +16%").
8. **Segments card.** A summary row for the whole course (rank, Δ Prior, Δ Best), then one row per sub-segment with rank, a bar for time gained vs Prior, Δ Prior and Δ Best.
9. **All metrics.** Five groups, each its own table with columns Metric, This run, Δ Prior, Δ Best:
   - Performance: Time, Pace, Avg HR.
   - Running form: Cadence, Stride, GCT, Vert osc, Vert ratio.
   - Conditions: Temp, Altitude acclimation.
   - Fitness and body: VO2 max, Resting HR, Weight, Fat %, Muscle %.
   - Load and recovery: Acute load, Load %, Sleep hrs, Sleep score, Awake hrs.
10. **Effort distribution.** Scatter of avg HR against total time for past runs. This run is highlighted. Points are tappable and show date, time and HR. Always label this run, the Prior run and the Best run.
11. **Mile splits** (at the bottom). Columns: Mile, Pace, HR, Δ Prior, Δ Best. One row per mile (the last may be partial, such as 0.9), plus an Avg row. Highlight the fastest and slowest mile. Each Δ compares the same mile index in the baseline run. If lap data does not exist, derive splits from the per-second records by cumulative distance, or raise it as an open question.
12. **Footer.** Activity ID.

## 3. Metric Catalog
Delta = this run − baseline, in the metric's native units. A change inside the neutral band renders gray. Units shown are the expected ones; confirm against the database.

| Metric | Unit | Better when | Neutral band | Group |
|---|---|---|---|---|
| Time | m:ss.s | lower | 2 s | Performance |
| Pace | m:ss.s /mi | lower | 3 s | Performance |
| Avg HR | bpm | lower | 1 | Performance |
| Cadence | spm | higher | 1 | Running form |
| Stride | cm | higher | 1 | Running form |
| GCT (ground contact time) | ms | lower | 3 | Running form |
| Vert osc | cm | lower | 0.3 | Running form |
| Vert ratio | % | lower | 0.3 | Running form |
| Temp | °F | lower | 2 | Conditions |
| Altitude acclimation | m | none (context only) | n/a | Conditions |
| VO2 max | | higher | 0.2 | Fitness and body |
| Resting HR | bpm | lower | 1 | Fitness and body |
| Weight | lb | lower (direction configurable) | 0.5 | Fitness and body |
| Fat | % | lower | 0.5 pt | Fitness and body |
| Muscle | % | higher | 0.5 pt | Fitness and body |
| Acute load | | none (context only) | n/a | Load and recovery |
| Load | % | none (context only) | n/a | Load and recovery |
| Sleep | hrs | none (context only) | n/a | Load and recovery |
| Sleep score | | higher | 2 | Load and recovery |
| Awake | hrs | none (context only) | n/a | Load and recovery |

Context-only metrics show a gray delta, never blue or orange.

## 4. Baselines and Derived Metrics
**Baselines** (always excluding the current run):
- Prior: the most recent earlier attempt on the same course.
- Best cycle: the fastest attempt in the current training cycle.
- Best 365: the fastest attempt in the last 365 days.
- Best ever: the fastest attempt of all time.
- With no baseline available, show "First attempt" and hide all Δ UI.

**Derived metrics** (compute in one tested place, not inside components):
- Speed % = baseline speed ÷ this run's speed × 100, where speed = distance ÷ time. Using speed rather than pace keeps small distance differences from distorting the result.
- Efficiency factor (EF) = meters per minute ÷ average heart rate.
- Efficiency % = this run's EF ÷ baseline EF × 100. Hide it if either run has no average HR. Show the raw EFs in the caption (for example "EF 0.95 vs 1.07").
- Fitness tile: VO2 max and resting HR, each with its change vs the selected baseline run's values. Show "–" if that run has none.
- Summary sentence: one line generated from these numbers (fitness up or down, speed and efficiency X% off the baseline).

## 5. Visual Language
- Palette: page background #0f1729, card #1c2740 with a 1px #2c3a55 border and 14px radius, tile #26334f. Text #e8edf5, muted #a9b8cf, neutral delta #c5d0e2, no-data #7f8fa8.
- Better #6cb2ff (blue), worse #ff9f5a (orange). Do not use green and red for good and bad.
- HR line #ff7a7a, elevation fill #32415e, selected chip #2f6df6 with white text.
- Spacing: 16px page padding, 12px between cards, 14px inside cards.
- Touch targets at least 44px. Tables are real tables with header scopes.
- Charts get a text label summarizing what they show, for accessibility.

## 6. Chart Scaling
Put scaling in one shared, unit-tested module of pure functions. Charts never compute their own limits inline. Suggested functions: `niceNum`, `niceTicks(domain, targetCount)`, `niceDomain(values, {pad, minSpan, include})`, `robustRange(values, loPct, hiPct)`, `divergingCap(absValues, {minCap, maxCap})`.

### 6.1 Principles (apply to every chart)
- P1. Scale by what the chart claims. Magnitude or ratio (bars, percent of best) uses a zero baseline. Position, trend or correlation (lines, scatter) uses a data-fit domain, never forced to zero, with labeled ticks. Change against a baseline is symmetric around zero.
- P2. One scale per chart. Rows that share a unit share an axis. Rows with different units are normalized first (6.2), then share one axis.
- P3. Domains come from data and are rounded outward to nice values (steps of 1, 2, 2.5 or 5 times a power of ten). Everything that must be visible (this run, the baseline, reference lines) sits inside the domain.
- P4. Clamp, don't distort. A value beyond the domain is drawn at the edge with an overflow marker (chevron or hollow dot), and its label stays true.
- P5. Floors stop small variances from exploding. Every domain has a minimum span so noise doesn't look like a trend. Every bar has a neutral band and a 2px minimum stub for non-zero values. Null draws nothing.
- P6. Stability: floors and caps keep the chart from rescaling wildly when I switch baseline chips. Transitions are brief (under 200ms) and respect reduced motion.
- P7. Tick density: about one tick per 56 to 72px, at most five ticks on a phone-width chart. Tick labels use the metric's native units and format.

### 6.2 Scorecard (mixed units)
- Normalize each row to "typical-variation units": u = Δ ÷ s, where s = max(1.4826 × MAD of that metric over my last 30 comparable runs, that metric's neutral band). Comparable means same course if at least 8 runs exist, otherwise all runs. History excludes the current run.
- All rows share one axis. Cap = clamp(round up to a nice value of max |u|, 2, 5), with ticks at ±1, ±2 and so on. Rows beyond the cap clamp to the edge with a chevron. The row label always shows the true native Δ plus percent.
- Fallback with fewer than 8 runs: use percent change vs the baseline, with the cap = nice round-up of max |pct|, bounded to 5% to 25%.
- Bar color follows direction. A change inside the neutral band is a gray stub.
- Why: weight, heart rate and pace vary very differently. Raw percent bars make weight look huge and heart rate look flat.

### 6.3 Speed % and Efficiency % tiles
- Zero-based track from 0 to 100%, with the 100% mark meaning "equal to the baseline". Above 100%, fill the track and show a "+x% vs baseline" badge. Do not rescale the track.

### 6.4 Segment gain bars (seconds)
- One linear scale for all rows. Domain from 0 to the nice round-up of the largest |Δ Prior|, with a floor of 10 s so a 3 s gain doesn't look big. Bars start at 0 with a 3px minimum.
- If any segment lost time, switch the card to a symmetric diverging scale with orange for losses.
- Format 60 s or more as m:ss.

### 6.5 Heart rate and elevation chart
- X axis is distance in miles, not time, so runs at different paces line up. Domain is 0 to total distance rounded up to the next 0.5 mile. Ticks every 1 mile (every 2 miles when the run is over 8 miles). Resample both runs onto a shared distance grid of about 150 points. If the baseline is shorter, truncate the overlay and say so.
- HR axis: robust range over both series (2nd to 99.5th percentile), padded by 4 bpm, rounded to nice values, minimum span 30 bpm, ticks every 10 bpm (every 5 if the span is under 30). Never start at zero. The warm-up ramp below the domain clips at the bottom edge. Median and max lines stay inside the domain.
- Draw a 15-second rolling median for the line, but compute displayed stats from raw data.
- Elevation uses its own hidden axis: min to max with a minimum span of 100 ft (30 m), so a flat course stays flat. The fill takes the bottom third of the plot, under the HR line, with only a small min-max label.

### 6.6 Effort distribution scatter
- X is total time (fastest on the left). Domain is the data range ±5%, minimum span 4 minutes, ticks from {1, 2, 5, 10} minutes. Y is avg HR, padded 1.5 bpm, minimum span 10 bpm, ticks from {2, 5}.
- With 8 or more points, set each domain from Tukey fences (1.5 × IQR). Outliers draw hollow at the edge. This run is always inside the domain.
- With fewer than 3 points, use ±10% around this run.

### 6.7 Mile splits (if bars are added later)
- Plot Δ against the baseline's same mile as diverging bars with a shared cap = max(10 s, nice round-up of max |Δ|). Never plot raw paces from zero.

### 6.8 Any future sparkline
- Data-fit domain with 10% padding and minimum span = 10 × that metric's neutral band (for example 10 bpm for HR, 30 s for pace, 5 lb for weight).

## 7. States and Performance
- Each card has a loading skeleton. Missing data shows "–", never a broken chart.
- A treadmill or no-GPS run hides the map, the HR/elevation overlay if there are no distance records, and the segments card.
- A first attempt hides all Δ UI.
- Fetch the screen's data in one request. Downsample series on the server to about 150 to 300 points per chart.

## 8. Reference Values (use for acceptance checks)
This run (4.9 mi, Beeler Summit, 19 Dec 2026): time 3193.1 s, pace 651.7 s/mi, cadence 168, stride 92, GCT 271, VO2 43.1, resting HR 46, weight 242.6, fat 31%, muscle 37%, acute load 715, load % 1, sleep 8.43 h, sleep score 85, awake 3.09 h, temp 75.7°F, altitude acclimation 0 m. Avg HR comes from the database.

Prior (26 Nov 2026): time 3267.4 s, temp 82.5°F, VO2 42.6, resting HR 47, acute load 687, sleep 8.48 h, sleep score 79, awake 3.3 h.

Best ever (11 Nov 2021): time 2764.1 s, pace 564.2 s/mi, avg HR 160, cadence 164, stride 105, GCT 246, vert osc 13, weight 218.2.

Expected results:
- Time Δ Prior −1:14 (blue), Δ Best +7:09 (orange). Pace Δ Best +1:27.
- Speed vs Best about 87%. Efficiency vs Best about 89% when this run's avg HR is about 156.
- VO2 +0.5 and resting HR −1 vs Prior, both blue. Acute load +28 vs Prior, neutral gray.
- Tests should cover every scaling function with empty input, a single point, identical values, outliers, a null baseline and tied values.

## 9. Known Issues to Fix, and Items Not in the Wireframe
Fix on the new screen:
- Gap is shown twice per card in the current Leaders views.
- "Rank" means all-time speed rank in one view and recency in another. Label it explicitly (segment rank vs all-time rank).
- Unchanged values (for example GCT 271 vs 271) are red. They must be neutral gray.
- Load % and Altitude acclimation appear stuck (1% and 0 m on every card). Check ingestion; if genuinely empty, show "–".
- Units are missing on most values.

Not shown in the wireframe:
- The heart rate and elevation chart (section 2, item 5, and 6.5). The current Recent screen has one, so it carries over, placed below the baseline chips.
- The wireframe's mile rows are empty placeholders because no lap data was available.
- Tap behavior on the effort distribution points.
