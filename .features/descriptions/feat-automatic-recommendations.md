---
feature-id: feat-automatic-recommendations
title: Automatic Recommendations
category: New Capability
created: 2026-12-15
---

# Feature: Automatic Recommendations

## 1. Problem
- I want to discover new music to put onto my playlists. I already have the 'generate rec' flag within the playlist configurations, but that setting currently doesn't trigger anything
- I want the recommendation process to utilize my existing ratings, put tracks not on that playlist onto a "recommendation" child playlist, and give the user the ability to promote or reject those songs.

## 2. What Good Looks Like
- B1: All tracks that are currently on a playlist with 'generate recs' enabled are enriched with various genre, tag, and popularity data from publically available apis (see "C:\Users\rickb\Downloads\spotify recommendations" for reference code on what might be possible)
- B2: All artists from tracks currently on a generate recs are similarly enriched enough to obtain recommendations
- B3: The basic enrichment occurs once, popularity enrichment occurs once per month
- B4: There is a background task that queues up songs that need enrichment (or enrichment refreshment) and processes 20-30 of them nightly.
- B5: Using the enrichment data along with my isrc elo ratings, similar tracks are pulled into a "possible recommendations" db table. The top 50 of those isrcs are pushed onto child playlist for recommendations.
- B6: From the now-playing UI, if the playlist is a child recommendation list, two new buttons appear -- one that will add the recommendation to the parent playlist, one that will "reject" the recommendation. Pressing both buttons will remove it from the recommendation playlist the next time recommendations are refreshed. Either button press will record the respective decision, so the same song is not recommended twice, and so the process can learn what is a good recommendation vs a bad recommendation
- B7: Playlists are not hard-coded, this is intended to work dynamically for any playlist configured to recieve recommendations.
- B8: API limits are respected, never more than 1 request per second, with exponential backoff of a denied request.
- B9: Depending on what information is out there, expectation is that the recommendations would generally 1) pull popular songs that are similar to the track or artist 2) pull songs from highly rated artists that aren't on the playlist 3) assign everything a "predicted" elo score based on my ratings so that the strongest recommendations are always at the top of the auto-generated recommendation playlist

## 3. Out of Scope
- Any changes to how autoshuffling works
- Any changes to the UI beyond the 'Now Playing'
- Any apis or remote sources that charge for access

## 4. Known Context (optional)
- There may be some legacy database table infrastructure to support this, as there was previously a streamlit recommendation engine that had various musicality. I beleive playlist relationshisp already has entries/links between parent playlists and remote/child recommendation playlists.

## 5. Open Questions (optional)
- None
