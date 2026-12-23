---
feature-id: feat-leaderboard-revamp
title: leaderboard revamp
category: Enhancement
created: 2026-12-22
---

# Feature: leaderboard revamp

## 1. Problem
- On a phone, the Last Effort date on the Leaderboards list wraps to three lines, which makes every row tall and shows few results at once.
- The table is wider than the screen, so the user has to scroll sideways to see attempts and elevation gain.
- The filter panel fills much of the first screen and pushes the results down.
- This affects finding and choosing a segment or course, which is the step before the drilled-in leaderboard page.
- When drilled in, the old leaderboard display had many poor visualization features, and should take advantage of the new recent activity layout
- I'm not sure if resting heartrate is being calculated or displayed correctly (e.g. activity id #25475073883 displays no resting heartrate data, but this should not be tied to the activity, and rather should pull from overnight or recent heartrate data.

## 2. What Good Looks Like
- B1: On a phone, each segment or course is one row with two lines, and nothing needs sideways scrolling.
- B2: Line one shows the name and the last effort date. The date stays on one line, in a short form such as "Dec 20". Efforts from earlier years also show the year.
- B3: Line two shows distance, elevation gain (in green) and number of efforts, lined up in the same positions on every row.
- B4: Long names are cut off with an ellipsis instead of pushing other values off the screen.
- B5: The whole row can be tapped to open that segment's or course's leaderboard.
- B6: The distance, attempts and elevation bars are gone from the phone layout and replaced by the numbers.
- B7: Search and a "Filters" button share one row, with the activity type choices directly below.
- B8: The bottom navigation bar never covers the last row.
- B9: When a segment or course is selected, it appears with the same layout and structure as the recent activity report layout (e.g. segment name at the top, last attempt date at the top, all comparisons defaulted to the prior attempt. The only change is that in this view, the segments container does not need to be displayed. Also, if the segment or course is less than 1 mile, the mile splits should not be displayed.
- B10: Resting heartrate is not tied to the specific activity or attempt -- it is calculated by day solely by looking at heart rate data over the course of the day -- if there is a gap in the ability of resting heartrate to be calculated, it should be assumed to match whatever the prior valid calculation was instead of showing none.
- B11: Any backend processing is done ahead of time or overnight, or part of activity processing to ensure the UI loads quickly and is responsive.

## 3. Out of Scope
- Changes to the Recent Activity Layout (aside from possibly fixing resting heartrate)
- Changes to any other activity module.

## 4. Known Context (optional)
- Sample segment selection wireframe: "C:\Users\rickb\vsProjects\PiFitness\.features\design_reference\sample_segment_selection.png"

## 5. Open Questions (optional)
- None
