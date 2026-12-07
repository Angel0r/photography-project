# Photography Management Platform

> A self-hosted, privacy-first platform for organizing, searching and analyzing
> photography collections.

**Status:** early development. Only the ingestion pipeline exists; the API,
orchestration and frontend are skeletons. See [Current state](#current-state).

## Overview

The goal is a searchable catalog of RAW and JPEG photographs across local and
network storage, without proprietary cloud services. Original files are never
modified.

**ClickHouse is the primary database** for the catalog, metadata and analytics.
MinIO stores derived images (thumbnails), not the catalog. Dagster keeps its
own operational state in local SQLite files.

```mermaid
flowchart TD
    NAS[Local storage / Unraid NAS] --> Worker[Python ingestion worker]
    Dagster[Dagster orchestration] -.planned.-> Worker
    Worker --> CH[(ClickHouse)]
    Worker --> MinIO[(MinIO thumbnails)]
    UI[Web frontend] -.planned.-> API[FastAPI]
    API -.planned.-> CH
    API -.planned.-> MinIO
```

Solid arrows exist today; dashed ones are planned.

## Current state

**Working**

- A Python worker scans the photo directory on startup and every 10 minutes
  (JPEG, PNG, HEIC, HEIF, Fujifilm RAF).
- For raster images it extracts EXIF and GPS data, computes a perceptual hash
  and uploads an orientation-corrected JPEG thumbnail to MinIO. RAF files get
  minimal metadata and no thumbnail.
- It computes a SHA-1 per file and skips files already recorded by file ID or
  hash (best effort, not a guarantee of idempotency).
- ClickHouse schema (`clickhouse/init/001_photos.sql`): `photos.raw_files`,
  `photos.enrichments` and the `photos.v_photos` view.

**Skeleton only:** FastAPI (`/` and `/healthz`) and a Dagster no-op job.

**Not started:** frontend, dbt, tests, duplicate/similarity search, tagging,
analytics, reverse geocoding.

**Known limitations**

- The init SQL runs only on a fresh ClickHouse volume. A volume created before
  `country`, `state` and `city` were added to `raw_files` needs a manual
  `ALTER TABLE` (or a volume reset) before ingestion inserts will succeed.
- EXIF extraction is best effort; capture-time conversion should not be
  relied on as timezone-correct.

## Getting started

**Prerequisites:** Docker with Compose v2 and a photo directory (or mounted
NAS share) on the Docker host. The default host path is
`/mnt/unraid/storage/Photos`; Compose does not mount the share itself.

1. Create your environment file and set credentials:

   ```sh
   cp .env.example .env        # PowerShell: Copy-Item .env.example .env
   ```

   `.env` is ignored by Git. `CH_PASSWORD`, `MINIO_ROOT_USER`,
   `MINIO_ROOT_PASSWORD` and `MINIO_BUCKET` are read from it, with insecure
   development defaults if unset.

2. If your library is elsewhere, change the host side of **both** photo bind
   mounts (`app` and `ingest`) in `compose.yaml`. Keep the container path
   `/photos`.

3. Start the stack:

   ```sh
   docker compose config --quiet
   docker compose up -d --build
   docker compose logs -f ingest
   ```

### Configuration

Variables in `.env.example`:

| Variable | Used for |
| --- | --- |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | MinIO credentials (also used by the app and ingest services) |
| `MINIO_BUCKET` | Thumbnail bucket (default `photo-thumbs`, created by the worker if missing) |
| `CH_HOST`, `CH_PORT`, `CH_USER`, `CH_PASSWORD`, `CH_DATABASE` | ClickHouse connection. `compose.yaml` sets host, port, user and database itself; only `CH_PASSWORD` is taken from `.env` |
| `UNRAID_USER`, `UNRAID_PASS` | Reserved for an optional CIFS/SMB volume; not used by `compose.yaml` today |
| `TZ` | Timezone (`Europe/Stockholm` in the example) |

`PHOTOS_ROOT` is fixed to `/photos` inside the containers.

| Service | Purpose | Host port |
| --- | --- | --- |
| ClickHouse | Primary catalog database | 8123 (HTTP) |
| MinIO | Thumbnail storage | 9000 (S3 API), 9001 (console) |
| App | FastAPI skeleton (`/healthz`) | 8080 |
| Ingest | Background photo scanner | none |
| Dagster | Orchestration skeleton | 3000 |

Data lives in the `ch_data` and `minio_data` volumes and survives
`docker compose down`. Dagster state is written to `dagster/storage/`
(git-ignored).

> **Security:** ports are exposed, connections are unencrypted and defaults are
> for development only. Change credentials and do not expose the stack beyond a
> trusted network until authentication is implemented.

There is no test suite yet; pytest is the intended choice.

## Repository layout

```text
app/                 FastAPI skeleton
clickhouse/init/     Initial ClickHouse schema
dagster/             Dagster config and no-op job
ingest/              Photo scanning worker
compose.yaml         Service definitions
.env.example         Example environment variables
```

## Roadmap

1. **Core catalog (MVP):** reproducible deployment, schema migration strategy,
   broader RAW support, idempotent ingestion, a paginated catalog API
   (`/photos`, `/photos/{id}`, thumbnails), a basic gallery, and tests.
2. **Asset management:** exact-duplicate and visual-similarity search, tags,
   ratings and collections, reverse geocoding, analytics dashboards,
   ingestion monitoring through Dagster.
3. **Intelligent workflows (optional):** AI-assisted tagging and semantic
   search, similar-image grouping; editing/export and publishing to be
   evaluated.

## Principles

- **Non-destructive:** never modify or delete source photographs; similarity
  must never trigger automatic deletion.
- **Privacy first:** photos and metadata stay local; external enrichment must be
  explicitly configured.
- **Data integrity:** keep file identity, content identity and perceptual
  similarity distinct, and define update semantics explicitly because
  ClickHouse does not enforce uniqueness.
- **Recoverability:** back up the catalog and configuration; derived assets
  should be regenerable. The catalog does not replace backups of originals.

## License

To be decided. No open-source license is assumed.
