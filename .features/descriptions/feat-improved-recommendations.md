---
feature-id: feat-improved-recommendations
title: Improved Recommendations
category: New Capability
created: 2026-12-31
---

# Feature: Improved Recommendations

## 1. Problem
- Automatic recommendations are packed full of the same artist with little variation
- Some recommendations don't have an estimated score
- No way to accept or reject recommendations without using now playing interface

## 2. What Good Looks Like
- B1: Top 50 recommendations can only features songs from the same artist a maximum of 5 times, and only songs from the same album a maximum of 2 times -- this will enforce more variety.
- B2: When viewing the playlist through the configuration, in the recommendation preview, each song has a green check button and a red x button, that either promotes the song into the playlist or "soft rejects" it. The row itself is updated to put the song title on the top line (without wrapping) and the other information beneath it, so each entry is more like a "card" than a table.

## 3. Out of Scope
- Any changes to any UI element other than playlist recommendations
- Any backend changes beyond those used to perform or populate recommendations.

## 4. Known Context (optional)
- None

## 5. Open Questions (optional)
- None
