# Step 4: Data Cleaning (Silver Layer, Iceberg)

`spark/jobs/silver.py` (PySpark 3.5, the `transform` service) reads the bronze files, types and normalizes every column, flattens and explodes the companyfacts JSON, handles duplicates, and writes five Apache Iceberg tables. They are registered in the Glue Data Catalog on Floci (database `silver`, Spark catalog `lake`) with data under `s3://ds4300-lake/warehouse/silver/`. Settings are under `[silver]` in [`config/pipeline.toml`](../config/pipeline.toml). Current counts are in the generated [step4_cleaning_counts.md](step4_cleaning_counts.md).

For each dataset the job reads the newest bronze prefix that has a `_manifest.json`, reads exactly the files the manifest lists, and checks the row count against it. Parquet is read with an all-string schema. The companyfacts JSON Lines are read as text and parsed with `from_json` and an explicit schema in which the taxonomy and tag levels are `MapType`s and every leaf is a string, so Spark never infers a schema over 12 GB of JSON.

## Tables

Every table also has `dup_count INT` and `is_duplicate BOOLEAN`.

| Table | Grain (natural key) | Main typed columns |
|---|---|---|
| `fsds_sub` | one filing (`adsh`) | `cik` (10-digit string), `cik_int BIGINT`, `name_normalized`, `sic INT`, `changed`/`period`/`filed DATE`, `accepted TIMESTAMP`, `fy INT`, `wksi`/`prevrpt`/`detail BOOLEAN`, `nciks INT`, `instance`, `instance_ticker_raw`, `instance_ticker`, plus the address and other `sub` columns |
| `fsds_num` | one reported value (`adsh, tag, version, ddate, qtrs, uom, segments, coreg`) | `ddate DATE`, `qtrs INT`, `value DECIMAL(28,4)` |
| `stooq_prices` | one ticker-day (`ticker, trade_date`) | `ticker` (normalized), `ticker_raw`, `trade_date DATE`, `open`/`high`/`low`/`close`/`volume DOUBLE`, `openint BIGINT` |
| `companyfacts_companies` | one company (`cik`) | `cik`, `cik_int BIGINT`, `entity_name_normalized`, `taxonomy_count`, `tag_count`, `fact_count`, `facts_in_scope` |
| `companyfacts_facts` | one fact value (`cik, taxonomy, tag, unit, accn, period_start, period_end`) | `period_start`/`period_end`/`filed DATE`, `val DECIMAL(38,6)`, `fy INT`, `accn`, `form`, `frame` |

## Types

- Dates in `YYYYMMDD` (FSDS, Stooq) and `YYYY-MM-DD` (companyfacts) become `DATE`. FSDS `accepted` becomes `TIMESTAMP`. It is US Eastern wall-clock time without a zone, and the session time zone is pinned to UTC so the digits are kept unchanged (Microsoft's 10-Q accepted at 16:06 ET is stored as 16:06). Step 5 relies on this for the 16:00 market-close rule.
- `fsds_num.value` is `DECIMAL(28,4)` and companyfacts `val` is `DECIMAL(38,6)`, exact types so growth rates and ratios carry no float error. `DECIMAL(38,6)` also fits the three values over 64 bits. The job counts values that would be rounded, overflow or use scientific notation: 0 for FSDS; for companyfacts 1,786 values have digits past the 6th decimal and 43,730 are written in scientific notation in bronze (same number, parsed exactly).
- Prices and volume are `DOUBLE`, because Stooq's split adjustment gives fractional volumes.
- 0/1 flags become `BOOLEAN`. Codes such as `fye`, `ein`, ZIPs, `accn` and `frame` stay strings because their leading zeros matter.
- Every string is trimmed and blanks become NULL. For every non-string column, the job counts non-blank values that failed to cast. There were 0 failures.

## Key normalization

| Key | Rule |
|---|---|
| CIK | Trim, cast to `BIGINT` (`cik_int`), left-pad to a 10-digit string (`cik`). No FSDS CIK is padded in the source, so all 26,703 were padded. companyfacts' JSON `cik` is a number in most documents, a string in 1,558, and missing in 2, where it is taken from `_id`. |
| Stooq ticker | Trim, uppercase, strip `.US` (all 9,506 tickers), convert `.` and `/` to `-` (`BRK.B` to `BRK-B`), and map preferred shares `JPM_D` to `JPM-PD` (378 tickers). No two raw tickers collapse to the same normalized one. |
| FSDS instance ticker | `instance_ticker_raw` is the instance file name's text before the first `-` or `_` (`aapl`); `instance_ticker` is that uppercased with a trailing 8-digit date removed (`main20260331_10q_htm.xml` gives `MAIN`; 1,502 prefixes had a date removed). The match to Stooq is done in Step 5. |
| Company names | Unicode NFKD, drop combining marks (diacritics, `É` to `E`), collapse whitespace, trim, uppercase. 250 companyfacts names changed through diacritic stripping and 47 had extra whitespace (FSDS: 0 and 4). |
| ZIP codes | US 4-digit ZIPs get their lost leading zero back (`6300` to `06300`). |

## Flattening and exploding companyfacts

Each document becomes one row of `companyfacts_companies` (the entity name and the document's sizes, computed with `aggregate` over `map_values` without exploding) and many rows of `companyfacts_facts`, produced by four nested `explode`s: facts into taxonomies, taxonomies into tags, tags into units, units into individual values.

All 6,027 documents hold 79,272,079 fact values (2009 to 2026). Exploding and deduplicating all of them would take most of the run time for data no question uses, so `companyfacts_facts` keeps values with `filed >= 2025-01-01` (`[silver.companyfacts].min_filed`, the same as the price start date). That covers every in-scope FSDS filing plus nine months before. It keeps 14,256,069 values and filters 65,016,010. The filtered values are counted, and the job fails unless values in documents = filtered + exploded.

## Duplicates

Both questions work at the filing level, so a duplicate row would double-count a filing or a price. We use three rules:

1. Exact duplicates are removed. A row is an exact duplicate if every source column is identical as the original string before typing, ignoring lineage columns (`source_quarter`, `source_file`). The copy with the smallest lineage value is kept. This is implemented with a 64-bit hash of the raw values carried through typing, so it costs a single shuffle.
2. Rows whose raw values differ but become identical after typing are removed and counted separately as `collapsed_after_typing`.
3. Natural-key duplicates that differ elsewhere are kept and flagged with `dup_count` and `is_duplicate`, so Step 5 can decide what to do with them.

| Table | Rows in | Exact dups removed | Collapsed after typing | Rows out | Rows flagged (keys) |
|---|---|---|---|---|---|
| `fsds_sub` | 26,703 | 0 | 0 | 26,703 | 0 |
| `fsds_num` | 15,038,040 | 3 | 0 | 15,038,037 | 252 (126 keys) |
| `stooq_prices` | 3,573,628 | 0 | 0 | 3,573,628 | 0 |
| `companyfacts_companies` | 6,027 | 0 | 0 | 6,027 | 0 |
| `companyfacts_facts` | 14,256,069 | 0 | 0 | 14,256,069 | 0 |

The 126 flagged `fsds_num` keys all have two different values for the same key. They are derivative tags where a filer reported several amounts FSDS's key can't tell apart, and none are tags used by Q1 or Q2. "Rows in = rows out + removed" holds by construction, so it is not a real check. The independent check is in Step 6, where `validate.py` recounts the exact duplicates from the bronze files with separate code and fails if the number differs.

## Idempotency and verification

Every table is written with `createOrReplace`, so reruns replace instead of appending. After each write the job expires old snapshots, deletes orphan files older than one hour, recounts the table and keeps at most 5 old metadata files. Two consecutive runs gave identical counts and the same number of objects per table.

`spark/jobs/verify_silver.py` checks that every table exists, row and flag counts match the counts file, `dup_count` matches the actual rows per key, every `cik` matches `^\d{10}$`, tickers are normalized, and no `companyfacts_facts` row was filed before the cutoff. All checks passed.

The job takes about 5.7 minutes with `local[4]` and a 3 GB driver heap, peaking at 4.07 GiB of container memory. Iceberg's vectorized Parquet reader is turned off because it crashed the JVM under arm64 Docker.

```bash
docker compose run --rm --no-deps transform     # only this step (bronze already in S3, floci running)
docker compose run --rm --no-deps transform /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /app/jobs/silver.py companyfacts   # one dataset
docker compose run --rm --no-deps transform /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /app/jobs/verify_silver.py  # checks
```
