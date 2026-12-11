# Step 2: Source Systems

## Overview

| Dataset | Source system | Location | Loaded by |
|---|---|---|---|
| A. SEC Financial Statement Data Sets (`sub`, `num`) | **PostgreSQL 16** | `sources` DB → `fsds.sub`, `fsds.num` | `bootstrap/load_sources.py` |
| B. SEC EDGAR companyfacts API | **MongoDB 7** | `edgar.companyfacts` collection | `bootstrap/load_sources.py` |
| C. Stooq U.S. Daily Prices (third dataset) | **PostgreSQL 16** | `sources` DB → `prices.daily` | `bootstrap/load_sources.py` |

Both databases run as containers in `docker-compose.yml`. The `bootstrap` service waits until both are healthy, loads everything from `data/seed/`, and writes the baseline counts.

## Why these systems

**A → PostgreSQL.** The data sets are published as flat, tab-delimited tables with a fixed, documented schema and a relational structure (`num.adsh` → `sub.adsh`, one filing to many values). That is exactly what a relational database is built for. Postgres `COPY` streams the ~16M `num` rows straight from the zip files quickly, and SQL makes it easy to check counts by quarter.

**B → MongoDB.** Each companyfacts response is one nested JSON document per company: `facts` is keyed by taxonomy (`dei`, `us-gaap`, `ifrs-full`, `srt`, ...), each taxonomy by XBRL tag (12,384 distinct taxonomy/tag pairs across the 6,027 documents), each tag by unit (`USD`, `shares`, `USD/shares`, ...), and each unit holds an array of reported values (`start`, `end`, `val`, `accn`, `fy`, `fp`, `form`, `filed`, `frame`). The keys are data, not a schema, so a fixed table layout would have to pivot or explode before load, which goes against ELT. A document store keeps each response exactly as the SEC returned it, keyed by `_id` = the 10-digit CIK from the file name (`CIK0000320193.json` → `0000320193`). Documents are up to 9.3 MB, under Mongo's 16 MB limit. Flattening and exploding happen later in Spark (Step 4).

**C → PostgreSQL (same instance as A).** The Stooq files are uniform CSV rows (ticker, date, OHLCV) with no nesting, so they are tabular like A. A second database engine would add nothing, so the prices go in their own `prices` schema to keep them separate from the SEC tables.

## Design decisions

- **All columns are `TEXT`.** The source systems mirror the published files exactly, keeping leading zeros, blanks, and odd values intact. Explicit typing happens in Spark in Step 4, so nothing gets coerced or lost before the raw extract.
- **Lineage columns.** `fsds.*.source_quarter` records which quarterly zip a row came from; `prices.daily.source_file` records the Stooq file path.
- **Scope at load.** Only `sub` and `num` from the 4 quarters in `config/pipeline.toml`. Stooq is limited to stock files (no ETFs) with `date >= 2025-01-01`. companyfacts covers only CIKs that filed a 10-K or 10-Q in those quarters (6,028; one, CIK 0001953940, has no XBRL facts and therefore no document), with each company's full fact history (2009–2026): the time filter is applied in Step 4, not at load.
- **Idempotent.** Each Postgres file loads in one transaction and is recorded in `meta.load_log`; rerunning `docker compose up` skips files already loaded. Mongo documents are upserted by `_id`, so duplicates can't occur, and the load is skipped when the collection already holds one document per zip member. The collection of the earlier design (`edgar.submissions`) is dropped.
- **Streamed, flat memory.** `companyfacts.zip` (849 MB, 11.95 GB of JSON) is never unpacked to disk: members are read one at a time and upserted in batches of at most 10 documents / 16 MB of JSON, retried on a dropped connection. Loading takes about 3 minutes. Mongo runs with `--wiredTigerCacheSizeGB 1` (instead of half the VM's memory) and settles at about 1.4 GB.
- **Integers beyond 64 bits.** Three `val`s (CIK 0001065088 `31354367947000000000`, CIK 0001098009 `999999999999000000000` twice) exceed BSON's 64-bit integer, so they are stored exactly as `Decimal128`; the extractor writes them back as the same JSON number (Step 3).
- **Known limitation: narrowing the scope doesn't purge old rows.** Because loaded files are skipped, removing a quarter from `[scope].fsds_quarters` or raising `price_start_date` leaves the earlier rows in Postgres, and they flow downstream. Narrowing the scope needs `docker compose down -v` (fresh volumes); widening it just loads the new files.
- **Verified on load.** The loader counts every data line in each seed file and fails unless file rows = loaded + rejected + filtered. For Stooq, *rejected* = malformed lines (not exactly 10 comma-separated fields; 0 in the current snapshot) and *filtered* = well-formed lines dated before `price_start_date` (17,276,673 of 20,850,301). Both are stored in `meta.load_log` and shown in the baseline counts. FSDS has neither.
- **No source spamming.** `seed/fetch_sources.py` downloads everything once into git-ignored `data/seed/` (4 FSDS zips; one download of the SEC's bulk `companyfacts.zip`, subset to the in-scope CIKs, instead of ~6,000 API calls). Stooq is a manual one-time download. `docker compose up` reads only from `data/seed/` (restored from the mirror by the `seed` service).

## How to run

```bash
cp .env.example .env                       # set SEC_USER_AGENT
python3 seed/fetch_sources.py --stooq-zip ~/Downloads/d_us_txt.zip   # one time (maintainers; otherwise the seed service downloads the mirror)
docker compose up --build
```

## Baseline counts

See [step2_baseline_counts.md](step2_baseline_counts.md), which `bootstrap` generates on every run (machine-readable copy: `step2_baseline_counts.json`, used by Step 3 to verify extracts).
