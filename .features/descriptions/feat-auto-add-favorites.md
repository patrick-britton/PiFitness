---
feature-id: feat-auto-add-favorites
title: Auto-add-favorites
category: New Capability
created: 2026-12-14
---

# Feature: Auto-add-favorites

## 1. Problem
- I want to use the spotify 'favorites' feature as a quick-add to the 'Car' playlist.

## 2. What Good Looks Like
- B1: When the 'autoshuffle playlist task' fires, a subroutine pulls the track list from the favorites list, and appends these tracks to the end of the "Car" playlist. This happens before shuffling, so that these tracks can appear on the next autoshuffled version of Car.
- B2: Once added to "Car" these tracks are removed from favorites.
- B3: Tracks are not removed from favorites until they have been confirmed as members of the playlist on both Spotify and in the local playlist-details page within the database.

## 3. Out of Scope
- No tracks are removed from the Car Playlist
- No tracks are added to any playlist other than Car -- except the down-stream affect of the auto-shuffled child playlist of Car picking up the new tracks.

## 4. Known Context (optional)
- None

## 5. Open Questions (optional)
- None
