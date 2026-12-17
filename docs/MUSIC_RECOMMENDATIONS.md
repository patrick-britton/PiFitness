# How Music Recommendations Work

PiFitness builds a personalized `<Playlist Name> (r)` recommendation playlist for every playlist where **Generate Rec** is enabled. Recommendations are tailored to **each individual playlist**, anchored by your own song ratings, and updated automatically.

---

## 1. Where the Information Comes From

For playlists with **Generate Rec** turned on, PiFitness enriches the songs and artists on those playlists using free public music databases (plus Spotify):

- **MusicBrainz:** Accurately identifies songs and artists and collects genre/style tags (e.g., *indie rock*, *synth-pop*, *90s hip-hop*).
- **ListenBrainz:** Provides community listen/listener counts and lists of similar tracks and similar artists.
- **Deezer:** Provides track popularity ranks, artist fan counts, and related artists.
- **TheAudioDB:** Provides additional genre/mood tags and popularity metrics.
- **Discogs** *(when configured)*: Provides release/artist style tags and popularity signals.
- **Spotify:** Resolves playable track IDs, provides track popularity scores (`0–100`), and supplies top tracks for similar artists.

*(New tracks and artists are enriched gradually in batches; popularity stats refresh weekly.)*

---

## 2. How Candidate Songs Are Chosen

PiFitness starts **strictly from the songs and artists already on that playlist** (your *Car* recommendations come from your *Car* playlist, not from other playlists you've been listening to):

1. **Similar Tracks:** Songs flagged as similar to tracks currently on the playlist.
2. **Similar Artists:** Songs by artists similar to the artists on the playlist (from both your local library and those artists' top tracks on Spotify).

Before any song is scored, PiFitness **automatically removes**:
- Songs already on the playlist, and
- Songs you have previously **Promoted**, **Soft Rejected**, or **Hard Rejected** for that playlist.

---

## 3. How Your Ratings Are Taken Into Account

Your **ELO ratings** (earned whenever you rank songs in **Now Playing**) form the **starting baseline** for every candidate's score:

1. **Playlist-specific artist rating first:** If you've rated songs by that artist on *this* playlist, PiFitness starts from your average ELO for that artist on this playlist.
2. **Your overall artist rating second:** If you haven't rated that artist on this playlist yet, it falls back to your average ELO for that artist across all your playlists.
3. **Playlist average fallback:** If it's a brand-new artist you've never rated, it starts from the playlist's overall average ELO (or `1500` if the playlist has no ratings yet).

This means artists you rate highly naturally rise to the top, while artists you rate lower start further down.

---

## 4. How Recommendations Are Ranked

Starting from the ELO baseline above, each candidate gets three adjustments:

- **Similarity (`-100` to `+100` points):** How closely the track or artist matches the songs/artists already on the playlist.
- **Genre & Tag Overlap (`-30` to `+120` points):** How well the candidate's genre/style tags match the overall tag profile of the playlist.
- **Popularity (`-50` to `+50` points):** A modest nudge based on general popularity (Spotify/ListenBrainz/Deezer) — helpful as a tiebreaker, but much smaller than your ratings and playlist match.

Candidates are sorted from highest predicted score to lowest, and the **top 50** are saved to your **Recommendations Preview** in Playlist Config and pushed to your `<Playlist Name> (r)` playlist on Spotify.

---

## 5. How Your Feedback Shapes Future Recommendations

When listening to a `(r)` playlist in **Now Playing**:
- **Promote:** Adds the song to the parent playlist, seeds its initial ELO rating, records the positive decision, and removes it from the recommendation queue.
- **Soft Reject / Hard Reject:** Removes the song from the `(r)` playlist and permanently excludes it from being recommended for that playlist again, while logging your decision for future scoring improvements.
