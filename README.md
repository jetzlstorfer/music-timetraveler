# 🕰️🧑‍🚀 Music Time Traveler

Find the very first time you listened to any song — powered by your **Spotify Extended Streaming History** (recommended), your **Last.fm scrobbles**, or both.

Log in with Spotify (or connect Last.fm), type a song title, pick from the autocomplete suggestions, and discover when you first played it, plus how many times since.

![Music Time Traveler app screenshot](docs/images/music-time-traveler.png)

[![Lint and Build](https://github.com/jetzlstorfer/music-timetraveler/actions/workflows/lint-build.yml/badge.svg)](https://github.com/jetzlstorfer/music-timetraveler/actions/workflows/lint-build.yml)
![Python](https://img.shields.io/badge/Python-Flask-blue)

## What's new

- 🟢 **Spotify is the preferred data source** — log in with Spotify and you get **the full app**: search, first-listen lookup, top tracks, recent plays, on-this-day, search history, and per-month listening trends — all driven by your imported Spotify history. Spotify wins because it's **instant** (single partition-keyed lookup, no API rate limits) and **complete** (every play back to account creation). Last.fm is fully optional.
- 🔐 **Log in with Spotify** — sign in via the Spotify OAuth flow (Authorization Code + PKCE). Your Spotify user id is your identity, so the same account on phone and desktop sees the same data. No passwords, no share links.
- 🎧 **Spotify import** — upload your Spotify Extended Streaming History (`.json` files or the raw `.zip`) and the app uses your private play data as the **primary** source for first-listen lookups (instant, no API rate limits, complete history back to your first play).
- 🔄 **One-click sync** — once logged in, click **Sync** to pull your last 50 plays from Spotify's `recently-played` API and append them to your imported history.
- 🪞 **Dual-source search** — log into Spotify, connect Last.fm, or both. When both are connected, autocomplete merges results and **Spotify takes priority** (because it's faster and more complete).
- 🎵 **Last.fm (optional, legacy)** — if you've been scrobbling for years and don't have a Spotify export, you can still drive the whole app from a Last.fm username alone.

## Architecture

```mermaid
flowchart LR
  user(["User<br/>(browser)"])

  subgraph app["Python Functions (Flex Consumption)"]
    api["WSGI → Flask<br/>app.py"]
    workers["Lookup and import triggers"]
    db["Database layer<br/>database.py"]
  end

  subgraph storage["Persistence"]
    sqlite[("SQLite<br/>(local dev)")]
    cosmos[("Serverless Cosmos DB<br/>existing data + jobs")]
    queues[("Storage queues<br/>lookups / imports")]
    blobs[("Private staging blobs")]
  end

  spotify[("🟢 Spotify Web API<br/>+ Extended Streaming History<br/>(preferred source)")]
  lastfm[("Last.fm API<br/>+ public library HTML<br/>(optional, legacy)")]

  user -->|HTTPS| api
  user -->|Create-only PUT| blobs
  api -->|Opaque job IDs| queues
  queues --> workers
  workers --> blobs
  workers --> db
  api --> db
  db -.->|"if no Cosmos<br/>credentials"| sqlite
  db -.->|"if Cosmos env vars set"| cosmos
  api ==>|"OAuth login<br/>recently-played"| spotify
  workers --> lastfm
  api -->|"track.getInfo<br/>user.getRecentTracks<br/>library scrape"| lastfm

  classDef store fill:#1f2937,stroke:#10b981,color:#e5e7eb
  classDef primary fill:#064e3b,stroke:#10b981,color:#d1fae5
  class sqlite,cosmos store
  class spotify primary
```

The same `database.py` API is used regardless of backend. Backend selection is automatic based on environment variables (see [Database](#database)).

## Setup

The app supports three configuration modes:

| Mode | Provides |
|---|---|
| **Spotify only** *(recommended — set the four `SPOTIFY_*` vars)* | The full app driven entirely by your imported Spotify history: search, first-listen, top tracks, on-this-day, etc. Instant lookups, complete history. No Last.fm key required. |
| **Both** | Spotify takes priority for first-listen and search. The Last.fm widgets remain available as a secondary source. |
| **Last.fm only** (set `LASTFM_API_KEY`) | Legacy mode for users with long Last.fm scrobble histories but no Spotify export. |

`/api/status` reports provider configuration. `/api/ready` also checks persistence and, when configured, the application queues and staging container. Neither endpoint calls the external providers.

1. **Set up Spotify** *(recommended)* — see [Setting up Spotify OAuth](#setting-up-spotify-oauth) below. This is the preferred path: instant lookups, full history, no rate limits.

2. **Get a [Last.fm API key](https://www.last.fm/api/account/create)** (optional). For `track.search` and `track.getInfo`, the key owner needs an active Pro subscription. [Last.fm error 33](https://www.last.fm/api/errorcodes) indicates that requirement isn't met. Spotify-only deployments can skip this step.

3. **Configure environment**:
   ```bash
   cp .env.example .env
   # Edit .env with your Spotify credentials and/or Last.fm API key
   ```

   Optional settings:
   - `LASTFM_LIBRARY_TIMEZONE` — timezone used when converting scraped Last.fm library dates into unix timestamps (default: `Europe/Vienna`).
   - `DB_PATH` — SQLite file path (default: `timetraveler.db`).
   - `COSMOS_CONNECTION_STRING` *(or `COSMOS_ENDPOINT` + `COSMOS_KEY`)* — switch persistence to Azure Cosmos DB.
   - `COSMOS_DATABASE_NAME` / `COSMOS_CONTAINER_NAME` — override default Cosmos names.
   - `SPOTIFY_BULK_INSERT_WORKERS` — parallelism when bulk-inserting Spotify plays into Cosmos (default: `16`).
   - `SPOTIFY_TOUCH_INTERVAL_SECONDS` — minimum interval between profile-TTL refresh writes on Cosmos (default: `3600`, i.e. once per hour). See [Data retention](#data-retention).

4. **Install & run**:
   ```bash
   python -m venv .venv
   source .venv/bin/activate   # Windows: .venv\Scripts\activate
   pip install -r requirements-dev.txt
   python app.py
   ```

5. Open http://127.0.0.1:5000. Plain Flask uses SQLite, a private `<DB_PATH>.staging` directory and an inline consumer (the `202` may arrive after processing). No cloud account is needed.

### Native Functions locally

Use Python 3.13, Azure Functions Core Tools v4 and a **fresh isolated** Azurite instance (`azurite --skipApiVersionCheck --location .azurite`). In a clean checkout without `.env` or `local.settings.json`, activate the venv and run `python smoke_host.py` on Linux. This creates local queues and a private staging container, starts and restarts the host, and uses a synthetic session and 211 MiB ZIP. It never needs real provider credentials. Use a disposable emulator directory for each run.

For interactive `func start`, use `FUNCTIONS_WORKER_RUNTIME=python`, `AzureWebJobsStorage=UseDevelopmentStorage=true`, an isolated `DB_PATH` and test-only provider settings. Use the queues `imports`, `lookups` and their `-poison` counterparts and container `staging` created above. For browser PUTs, configure **emulator-only** Blob CORS for the exact local origin as in `infra/resources.bicep`. Register the local callback on port 7071 with a test Spotify application. Never point local workers at production queues.

### Dev Container

Open this repo in VS Code with the Dev Containers extension — it will auto-create the venv and install dependencies.

### Running tests and linting

**Lint with Ruff:**
```bash
make lint
```

**Run tests:**
```bash
make test
```

or directly:

```bash
pytest
```

## Spotify

### Setting up Spotify OAuth

The app uses Spotify's [Authorization Code + PKCE](https://developer.spotify.com/documentation/web-api/tutorials/code-pkce-flow) flow with a server-side client secret. To enable it:

1. Create a Spotify app at https://developer.spotify.com/dashboard.
2. Copy the **Client ID** and **Client Secret** into your `.env` (`SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET`).
3. Add a **Redirect URI** in the Spotify dashboard that exactly matches `SPOTIFY_REDIRECT_URI`. For local dev: `http://127.0.0.1:5000/api/spotify/callback`. For production: `https://<your-host>/api/spotify/callback`.
4. Generate a Fernet key for encrypting refresh tokens at rest:
   ```bash
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```
   Store the output as `SPOTIFY_TOKEN_ENCRYPTION_KEY`. **Keep this stable** — rotating it invalidates every stored refresh token (users will have to log in again).

The OAuth scopes requested are `user-read-email user-read-recently-played`. If any of the four env vars above are missing the **Log in with Spotify** button is hidden and the auth endpoints return `503`.

### Logging in & sync

Click **Log in with Spotify** to start the OAuth flow. After you grant access you're redirected back and a `spotify_session` cookie (HttpOnly, `SameSite=Lax`, 30-day TTL) is set. The session id's SHA-256 hash is what's stored server-side; the raw cookie value never leaves your browser.

Once logged in:
- **Sync** calls Spotify's `/v1/me/player/recently-played` to fetch your last 50 plays and merges them into your imported history (deduplicated).
- **Logout** removes the server-side session and clears the cookie.

The sync API only returns the most recent 50 plays — for years of history use the GDPR export below.

### How to import your full history (GDPR export)

1. Log into https://www.spotify.com/account/privacy and request your **Extended Streaming History** (not the basic one — the extended export contains every play back to account creation, with full track metadata and play timestamps).
2. Spotify emails you a download link within ~5 days. The download is a `.zip` containing one or more `Streaming_History_Audio_*.json` files.
3. In the app, log in with Spotify, then select the `.zip` or individual `.json` files. Up to 100 files and 500 MiB **combined**. The browser sends files directly to private storage, not through the Functions HTTP request limit. Each create-only URL is scoped to one generated name for 30 minutes. Refresh older tabs: the legacy multipart endpoint returns `410` for requests that reach Flask; the host can reject oversized requests earlier.

Finalization compares committed sizes, file signatures and ETags with the authenticated job. Workers pin those ETags, stream JSON and seek through ZIPs with bounded reads (500 MiB per entry, 2 GiB expanded total). Completed, failed and cancelled jobs remove staging files. Abandoned blobs become eligible for lifecycle deletion after one day, not necessarily immediately. Local cleanup runs on the next initialization. Cancellation stops further batches, not already saved plays; **Clear data** deletes those too. Re-upload after an interruption is safe.

### What gets imported

Each play in the export becomes one row, after filtering:

- **Music only** — podcasts and audiobooks (where `master_metadata_track_name` is null) are skipped.
- **30-second minimum** — plays under 30 s are skipped, matching Spotify's own counting threshold. The "filtered" number you see after upload is the count of plays excluded for these reasons.
- **Re-uploads are deduplicated** — a deterministic per-play ID means uploading the same file twice doesn't create duplicates.

### Data retention

When the Cosmos DB backend is in use (production), Spotify data has a **90-day TTL** that is refreshed on every authenticated access:

- The profile document's TTL is bumped on each successful request you make (throttled to once per `SPOTIFY_TOUCH_INTERVAL_SECONDS`, default 1 hour).
- Play documents' TTLs are refreshed by re-uploading your Spotify export — the deterministic dedup means it's a safe no-op for plays you already have.
- If you stop using the app for 90 days, your imported data is automatically deleted. Re-upload at any time to restore it.

Local SQLite plays have no expiry. Short-lived job, session and OAuth records still enforce expiry.

### How lookup works with both sources

```mermaid
flowchart TD
  start([User searches for a track]) --> spotify_check{"Spotify<br/>connected?<br/>preferred"}
  spotify_check -- yes --> spotify_q[Query spotify_plays<br/>partition = profile_id]
  spotify_q --> spotify_hit{Found?}
  spotify_hit -- yes --> done_spotify(["Return result<br/>source: spotify<br/>(instant, complete)"])
  spotify_check -- no --> lastfm_check{"Last.fm<br/>connected?<br/>(fallback)"}
  spotify_hit -- no --> lastfm_check
  lastfm_check -- yes --> cache[Check Last.fm cache]
  cache --> cache_hit{Cached?}
  cache_hit -- yes --> done_cache([Return cached result])
  cache_hit -- no --> api_lookup[track.getInfo →<br/>library scrape →<br/>recent-tracks fallback]
  api_lookup --> done_lastfm(["Return result<br/>source: lastfm"])
  lastfm_check -- no --> not_found([Not found])

  classDef instant fill:#064e3b,stroke:#10b981,color:#d1fae5
  classDef api fill:#1e3a8a,stroke:#3b82f6,color:#dbeafe
  class done_spotify instant
  class done_lastfm,done_cache api
```

### Clearing data & logging out

- **Clear data** (`DELETE /api/spotify/data`) removes every play document from `spotify_plays` for your profile but keeps your session and profile so you can re-upload.
- **Logout** (`POST /api/spotify/logout`) deletes the server-side session record and clears the cookie. Your imported plays and profile remain — log in again with the same Spotify account to access them.
- To fully purge a profile, log out and revoke the app from your Spotify account settings; the profile + plays expire automatically after the 90-day TTL on the Cosmos backend.

## Database

The app supports two persistence modes, chosen automatically:

```mermaid
flowchart LR
  start([App start]) --> check{COSMOS_CONNECTION_STRING<br/>or COSMOS_ENDPOINT+KEY set?}
  check -- yes --> cosmos[("Azure Cosmos DB<br/>searches<br/>spotify_profiles<br/>spotify_plays<br/>spotify_sessions")]
  check -- no --> sqlite[("SQLite file<br/>searches<br/>artist_first_listens<br/>spotify_profiles<br/>spotify_history")]
```

| Cosmos container | Partition key | Holds |
|---|---|---|
| `searches` | `/username_normalized` | Last.fm first-listen cache + per-artist first-listen cache |
| `spotify_profiles` | `/profile_id_normalized` | One doc per Spotify user — display name + Fernet-encrypted refresh token + last-sync timestamp |
| `spotify_plays` | `/profile_id_normalized` | One doc per Spotify play (deterministic SHA-1 ID for natural dedup) |
| `spotify_sessions` | `/session_id_hash` | Server-side session records (SHA-256 of the session cookie value), 30-day TTL |
| `jobs` | `/id` | Single-use PKCE state (10 min), work and progress (24 h active, 5 min after lookup or 10 min after import), deletion fences; per-item TTL enabled |

Per-user partitioning means every Spotify query is a single-partition lookup — fast and RU-cheap.

To run the Cosmos path locally, start the Azure Cosmos DB emulator in Docker and point the app at it:

```bash
docker pull mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview
docker run -d -p 8081:8081 -p 1234:1234 mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview

export COSMOS_CONNECTION_STRING='AccountEndpoint=http://localhost:8081/;AccountKey=<emulator-key>;'
python app.py
```

The emulator exposes the database endpoint on `http://localhost:8081` and the local data explorer on `http://localhost:1234`. The required containers are created on demand.

## Deploy to Azure

The template targets Python 3.13 on Linux Flex Consumption (no always-ready instances), using one Standard LRS storage account for host, deployment, staging and queue data. A system-assigned identity accesses the named containers and queues and signs short-lived user-delegation grants. No image build or registry is needed. Execution, Cosmos RUs, storage, transactions and logs can still incur charges.

### Approval and staging

1. **Before provisioning**, privately record the subscription, existing resource group, original `AZURE_ENV_NAME` and `AZURE_LOCATION`, serverless Cosmos account/database, container keys and TTLs above, credential references, DNS/TLS bindings and known-good Functions release commit. Keep the same session hash, Fernet key and production `https://<existing-host>/api/spotify/callback`. Do not export production data. The template references the original group, account and `lastfm-timetraveler` database as existing and manages only `jobs` in that database. `REQUIRE_COSMOS=1` prevents fallback to SQLite.
2. Compile with `az bicep build --file infra/main.bicep --stdout`. For each approved target, use Azure CLI subscription deployment **what-if** with the template and securely resolved parameters from `infra/main.parameters.json`. Review privately; stop on replacements, deletions, unexpected account names or secret changes. Do not pass secrets in command history. Use incremental deployment only. After explicit approval use `azd provision` with that exact environment and the provider settings above. `CUSTOM_DOMAIN_NAME` adds the existing HTTPS origin to Blob CORS; it does not bind DNS or certificates.
3. Stage first against a separately approved **isolated** Cosmos environment with matching containers, distinct storage and test credentials. Exercise the real Cosmos paths, user-delegation PUTs, retries, duplicate delivery, deletion and OAuth across cold starts before production. Verify `/api/ready`, the candidate hostname, domain ownership verification, certificate provisioning and the rollback binding. Never enable two consumers on the same jobs.

### CI and release

`.github/workflows/lint-build.yml` runs Ruff, pytest, Bicep validation and a native host smoke test against an extracted Linux ZIP. Every push or merge to `main` runs verification and then deploys the verified ZIP to the Function App (infrastructure is not provisioned). Keep a `main`-only branch policy on the GitHub `production` environment (no required reviewers, so deploys run automatically), and scope its OIDC federated identity to code deployment on the intended Function App. Set environment variables `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` and `AZURE_FUNCTIONAPP_NAME` (from provisioning). The **Deploy verified Functions ZIP** workflow can also be dispatched manually on `main` with approval enabled. The retained `azure-aca-deploy.yml` filename now targets Functions only; it verifies the ZIP digest and does not rebuild it.

The deployment preflight rejects a target that is not running Python 3.13. Changing the template does not update an existing app: a runtime upgrade requires separate approval and an isolated staging rehearsal before production. Updating the runtime and deploying its matching ZIP are separate operations, so the existing Python 3.12 package may be incompatible during the transition. Do not merge and rely on automatic deployment until an approved transition and rollback plan accounts for that gap. Rollback must likewise coordinate the runtime and its matching ZIP.

### Verification and recovery

- Keep the public CNAME pointing directly to the Function App hostname, retain the `asuid` TXT record and verify the site-scoped managed certificate and SNI binding. Code releases don't require DNS changes. Verify HTTPS, login/callback, sync, upload, first listen, history and logout. Test deletion only with isolated fixtures.
- Monitor failures, oldest queue message, expired leases and poison queues without logging query strings, signed URLs or user data. Messages contain only IDs. After five deliveries poison handlers mark failures; investigate the cause before replaying work. Never replay deleted or cancelled jobs.
- **Rollback:** pause intake, reconcile queued IDs with the job ledger and drain or disable queue triggers. Revert the faulty code through a reviewed PR to `main`, then deploy via the same approved ZIP workflow. Verify job compatibility before resuming workers. Retain staging data and job records within their retention windows. Do not restore over newer Cosmos records or point DNS at the retired container hostname.
- Compare private 7- and 30-day costs at similar traffic, including storage and logging. Confirm the registry meter stops after billing settles.

## How it works

- **Autocomplete** — calls `/api/spotify/search` (your imported plays) and/or Last.fm's `track.search` in parallel; results are merged with **Spotify hits taking priority**.
- **First listen (Spotify, preferred)** — single partition-keyed Cosmos query (or indexed SQLite lookup): `MIN(played_at_unix)` for `(profile_id, track, artist)`. Always instant, no API rate limits, complete history.
- **First listen (Last.fm, fallback)** — `track.getInfo` for play count, then a public-library HTML scrape for the oldest scrobble; falls back to scanning `user.getRecentTracks` pages backward.
- **Async lookups** — cache hits and Spotify-only results are immediate. A Last.fm miss returns `202` with a server-generated `lookup_id`; poll `/api/lookup-progress?lookup_id=` from the same browser. A separate HttpOnly owner cookie authorizes access to shared progress.
- **Scrape resilience** — public Last.fm HTML page fetches use retry/backoff for transient failures (timeouts, connection errors, `429`, `5xx`).
- **Caching** — confirmed Last.fm lookups are written to the `searches` container/table. Spotify lookups don't need a cache — they're already instant.
- Built with **Flask** (backend) and vanilla **HTML/CSS/JS** (frontend, single file: [`static/index.html`](static/index.html)).

### Endpoints

| Endpoint | Description |
|---|---|
| `GET /api/status` | Health check — verifies the API key is configured |
| `GET /api/ready` | Readiness probe — tests API key and database connectivity |
| `GET /api/user/validate?username=` | Validates a Last.fm username and returns profile info |
| `GET /api/user/top-tracks?username=&period=` | Top tracks for a user (`7day`, `1month`, `3month`, `6month`, `12month`, `overall`) |
| `GET /api/user/recent-tracks?username=` | Recently scrobbled tracks |
| `GET /api/on-this-day?username=` | What the user listened to on this day 1, 2, 5, and 10 years ago |
| `GET /api/search?q=` | Last.fm autocomplete search (minimum 2 characters) |
| `GET /api/first-listen?track=&artist=&username=&profile_id=` | Find the first scrobble (returns `202` with a `lookup_id` for async polling). Both `username` and `profile_id` are optional but at least one must be provided. |
| `GET /api/lookup-progress?lookup_id=` | Poll progress of an async first-listen lookup |
| `GET /api/artist-image?artist=` | Fetch an image URL for an artist |
| `GET /api/artist-first-listen?artist=&username=&profile_id=` | First time a user heard any track by the given artist |
| `GET /api/history?username=` | All cached first-listen results for the given Last.fm username |
| `GET /api/listening-history?username=&track=&artist=` | Per-week play counts for a track (Last.fm only) |
| `GET /api/spotify/login` | Start the OAuth flow (302 redirect to Spotify) |
| `GET /api/spotify/callback` | OAuth callback — exchanges the auth code for tokens and creates a session |
| `POST /api/spotify/logout` | Delete the server-side session and clear the cookie |
| `GET /api/spotify/status` | Reports `logged_in`, profile id, display name, and import stats |
| `POST /api/spotify/upload/init` | Send `files: [{name, size}]`; PUT each file to its returned URL as a block blob |
| `POST /api/spotify/upload/finalize` | Send `job_id` and ordered `etags`; returns `202` with `job_id` and `files_queued` |
| `POST /api/spotify/upload/cancel` | Cancel by `job_id` and remove staging data |
| `GET /api/spotify/import-progress` | Poll progress of an in-flight Spotify history import |
| `POST /api/spotify/sync` | Pull the last 50 plays from Spotify's `recently-played` and append them |
| `DELETE /api/spotify/data` | Clear imported plays for the logged-in user |
| `GET /api/spotify/search?q=` | Autocomplete over the user's imported Spotify tracks |

All `/api/spotify/*` endpoints (except `login`, `callback`, and `status`) require a valid `spotify_session` cookie.
