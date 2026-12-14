---
feature-id: feat-scrabble-shakeup-solver
title: Scrabble Shakeup Solver
category: New Capability
created: 2026-12-14
---

# Feature: Scrabble Shakeup Solver

## 1. Problem
- This is a new feature, similar to the external-user facing 'beach changer'. It is intended to allow a user playing the mobile game "Scrabble Shakeup" to upload a screenshot, and to help identify the optimal play.

## 2. What Good Looks Like
- B1: User can easily upload a single screenshot from their mobile device
- B2: Program will process the image, identifying the current board layout, which letters/words appear where, and where the point-multiplier tiles appear.
- B3: The program will also verify the existing tiles (or blank tiles) on a users rack.
- B4: Program will identify a list of all possible, valid plays form a tile rack, comparing the entries against a dictionary
- B5: Program will calculate the point values of the tiles used against the displayed board to rank a specific play (which may contain multiple words depending on how it is laid out) based on the total points scored
- B6: screenshot detection should also attempt to identify any round-specific rules in play.
- B7: Program is accessible via a dedicate endpoint, keeping the user away from the primary app functionality.
- B8: Some prework has been done and located here: "C:\Users\rickb\Downloads\scrabble_vision\scrabble_vision" -- this code should be leveraged and incorporated -- copied into the repo as appropriate, while leaving the original path intact.

## 3. Out of Scope
- None

## 4. Known Context (optional)
- This is mobile only
- We'll need to identify and download the correct dictionary
- I can use external agents to help with tricky features, as long as they are plug-and-play
- This must be optimized for SPEED at every step of the way.

## 5. Open Questions (optional)
- None
