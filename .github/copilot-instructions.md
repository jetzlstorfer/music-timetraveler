# Copilot Instructions

## Build & Run

```bash
pip install -r requirements-dev.txt
python app.py              # dev server on :5000
make dev                   # Flask debug mode
```

## Testing and Linting

**Lint with Ruff:**
```bash
make lint                  # or: ruff check .
```

**Run tests:**
```bash
make test                  # or: pytest
pytest test_app.py::TestFirstListen::test_track_found_with_exact_date
pytest -k "artist"         # run tests matching keyword
```

Tests use an `isolated_db` autouse fixture that patches `database.DB_PATH` to a temp file per test — no setup needed. External Last.fm and Spotify API calls are mocked with `unittest.mock.patch`; see the helper functions `_track_info_response`, `_library_page_html`, and `_recent_tracks_response` at the top of `test_app.py` for building fake responses. Spotify-related tests live in `TestSpotifyOAuth`, `TestSpotifyUpload`, `TestSpotifyAuthEndpoints`, `TestSpotifySync`, and `TestSpotifyFirstListen`.

## Architecture

**Flask + vanilla JS single-page app.** No frontend build step — `static/index.html` is served directly.

### Key files

- `app.py` — Flask routes, provider logic and `run_job` queue consumer
- `function_app.py` / `host.json` — prefix-free WSGI, Storage Queue and poison triggers
- `database.py` — SQLite and Azure Cosmos DB persistence, including conditional job writes and `save_spotify_plays`
- `jobs.py` / `staging.py` — job leases, deletion guards, PKCE state, queue dispatch, private upload grants and seekable Blob reads
- `static/index.html` — the entire frontend (HTML + CSS + JS in one file)
- `infra/` — Azure Bicep templates for Linux Functions Flex Consumption

### Async first-listen lookup pattern

Spotify-only and cache hits are synchronous. Last.fm misses return `202` with a server-generated `lookup_id`; poll `/api/lookup-progress?lookup_id=` with the same owner cookie. Queue only opaque IDs. Plain Flask consumes inline; Functions uses `lookups` and `imports`. Never launch detached work after a response. Tests use `_await_first_listen()` and `_stage_upload()`.

### First-listen resolution strategy (in order)

1. Check the database cache
2. Call `track.getInfo` for play count and metadata
3. Scrape the public Last.fm library page for the oldest scrobble date
4. Fall back to scanning `user.getRecentTracks` pages backward

### Database abstraction

`COSMOS_CONNECTION_STRING` or `COSMOS_ENDPOINT` + `COSMOS_KEY` select Cosmos. SQLite is local only; Azure requires Cosmos. Keep the existing `searches`, `spotify_profiles`, `spotify_plays`, and `spotify_sessions` identities, partition keys and TTLs. The `jobs` container uses `/id`, conditional writes and per-record TTL. Preserve batch receipts for idempotent retries.

### Spotify integration

`/api/spotify/login` → `/api/spotify/callback` consumes shared single-use PKCE state. Keep `SPOTIFY_TOKEN_ENCRYPTION_KEY` (Fernet), the `spotify_session` cookie and its server-side SHA-256 hash stable. Trust the verified session, not a supplied profile or job ID. Use `/api/spotify/upload/init`, direct create-only PUTs, `/finalize` and `/api/spotify/import-progress`. Preserve the 30-second filter, cancellation and deletion fences. Never log user history, OAuth data or signed URLs.

### Artist first-listen

Track lookups *update* an existing artist first-listen cache entry if the track's date is earlier, but never *create* one — creation only happens via the dedicated `/api/artist-first-listen` endpoint which does a full artist-wide library scrape.

## Conventions

- **No framework for the frontend** — vanilla HTML/CSS/JS only, all in `static/index.html`
- **`lastfm_get()`** wraps all Last.fm API calls with retry logic (3 attempts, exponential backoff)
- **Text normalization** uses `casefold()` and whitespace collapsing (see `normalize_lastfm_text` in `app.py` and `_normalize_lookup_value` in `database.py`)
- **Test classes** group tests by feature area (e.g., `TestFirstListen`, `TestHistory`, `TestArtistFirstListenEndpoint`)
- **Environment config** via `.env` file loaded with `python-dotenv`; see `.env.example` for all variables
- **Deployment**: see README for isolated native host smoke tests and the approved `main`-only OIDC ZIP release. Roll back through the same workflow, not a container image or DNS change. Provisioning, production auth/DNS and retirement require separate explicit approvals.
