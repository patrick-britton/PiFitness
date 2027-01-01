---
feature-id: feat-health-module-and-new-homepage-tiles
title: Health Module and new homepage tiles
category: New Capability
created: 2027-01-01
---

# Feature: Health Module and new homepage tiles

## 1. Problem
- The legacy photo intake and measurement intake has never been rebuilt
- There's no way to view a chart of my weight
- I need a way to update my training cycles
- I need a way to set a target weight & date

## 2. What Good Looks Like
- B1: The heath module combines the photo & measurement intake
- B2: Photo intake allows for two photos to be uploaded -- a front image and a side image, stored in the local storage path + body_photos folder. Photos are renamed as front_<created_timestamp> and side_<created_timestamp>
- B3: Below the photo intake buttons, a simple form exists for capturing 4 body dimensions -- Butt, Waist, Belly, Chest -- these values are in millimeters
- B4: A tile on the home page displays my current (most recent) weight in pounds, shows the delta vs 7 days ago, and has a simple sparkline indicating the last 7 days trend.
- B5: Clicking on the weight tile displays a chart with my weight for the last 30 days, and the projection until the weight target date (defined in B6). The projection should never exceed 1 lb per day, and should never go below 170 lbs. The extent of the axis should be the max of any weight in range or the target, and the min of any weight in range or the target. The target weight should be drawn as a reference line -- the max & min of the axis should probably be buffered by 5 lb on either side to ensure all lines are visible. The tile should also have a streak indicator for how many consecutive days I have recorded at least 1 weight.
- B6: Within the health module, I want a simple entry form to submit 1) the start date of a new training cycle 2) a new target weight (in lbs) 3) a target weight attainment date

## 3. Out of Scope
- Any UI changes outside of the health module and homepage

## 4. Known Context (optional)
- There may be backend tables already for body dimensions and photo metadata, training_cycles, and potentially weight targets. These can be preserved, but rebuilt/transformed to fit the current requirements. Training Cycle especially should be cautiously integrated, given it's existing use in the leaderboards.

## 5. Open Questions (optional)
- None
