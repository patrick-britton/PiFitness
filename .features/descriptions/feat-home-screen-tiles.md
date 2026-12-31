---
feature-id: feat-home-screen-tiles
title: Home Screen tiles
category: New Capability
created: 2026-12-31
---

# Feature: Home Screen tiles

## 1. Problem
- Home screen is currently blank needs to show important information

## 2. What Good Looks Like
- B1: Homescreen is made of informative tiles that allow drilling into charts, other information, or navigation to other parts of the app
- B2: Homescreen displays an indicator icon with the text 'N failing tasks' if any background task failed in its most recent attempt. Clicking on this displays the list of failing tasks with the consecutive failure count.
- B3: Homescreen displays a very simple measure of the database health -- currently monitored by a background task, but not utilized anywhere. Clicking this tile provides information about the score/grade/health measurement.
- B4: Homescreen displays the active calorie deficit -- calories consumed (positive) minus calories burned via activity minus calories burned through the base rate. This will require a new calculation of the base rate that will evolve over time, as it compares consumption and burned via activity against the actual changes in my body composition. I would expect this to be positive if I've just eaten a meal, negative if I've been fasting or just completed a big workout. Clicking on this tile will show a line chart of the last 24 hours, that includes reference points for any food eaten or activities consumed. I would expect the line to gracefully decline (in 15 minute increments) in between such events -- and if the activity itself is longer than 15 minutes, it would break the calories burned from that activity into their own buckets.
- B5: The coffee & smoothie buttons are moved into their own tile, with an additional 'plus' button for adding any other food. Clicking the plus button takes the user to the food-add screen.

## 3. Out of Scope
- Changes to any other screen besides the home screen.

## 4. Known Context (optional)
- None

## 5. Open Questions (optional)
- None
