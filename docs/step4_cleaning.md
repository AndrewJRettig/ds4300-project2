# Step 4: Data Cleaning (Silver Layer, Iceberg)

## Overview

`spark/jobs/silver.py` (PySpark 3.5) reads the bronze files from S3, types and normalizes every column, flattens and explodes the EDGAR companyfacts JSON, derives a ticker candidate from the FSDS instance file name, handles duplicates, and writes five **Apache Iceberg** tables. The tables are registered in the **AWS Glue Data Catalog** (Glue database `silver`) with data and metadata under `s3://ds4300-lake/warehouse/silver/<table>/`. Locally, S3 and Glue are provided by **Floci** (`floci/floci:2.6.0`, the AWS emulator used in class, at `http://floci:4566`). The same code runs against real AWS if the `AWS_*` endpoint variables are left unset.

It runs as the `transform` service in `docker-compose.yml`. The service starts only after `extract_load` exits successfully, so `docker compose up` runs bootstrap → extract_load → transform in order.

| Component | Version / setting |
|---|---|
| Base image | `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu` (Spark 3.5.5, Hadoop 3.3.4 client, Java 17, Python 3.10) |
| Jars (baked into the image from Maven Central) | `iceberg-spark-runtime-3.5_2.12:1.7.1`, `iceberg-aws-bundle:1.7.1` (Glue client + S3FileIO, AWS SDK v2), `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` (S3A, for reading bronze) |
| Catalog | Spark catalog `lake` = `org.apache.iceberg.aws.glue.GlueCatalog`, `glue.endpoint` = `AWS_ENDPOINT_URL`; tables are `lake.silver.<table>` |
| File IO | `org.apache.iceberg.aws.s3.S3FileIO`, `s3.endpoint` = `S3_ENDPOINT_URL`, path-style access |
| Config | `[silver]` in [`config/pipeline.toml`](../config/pipeline.toml) (catalog name, catalog type, namespace, warehouse prefix); bucket from `S3_BUCKET`; credentials and endpoints from the `x-aws-env` block in `docker-compose.yml` (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`, `AWS_REGION`) |

**Reading bronze.** For each dataset, the job lists `s3a://<bucket>/raw/<dataset>/` and picks the newest `YYYY-MM-DD/` prefix that has a `_manifest.json`, since the manifest marks a complete load. It reads **exactly the files the manifest lists** (`bronze_files()` in `spark/jobs/common.py`), never a `part-*` glob, because a failed extract can leave unlisted part files in the prefix (Step 3). The files are read with an explicit schema: all strings for the Parquet datasets. The companyfacts JSON Lines are read **as text** and parsed with `from_json` and an explicit schema in which the taxonomy and tag levels are `MapType`s (their keys are data: 12,384 distinct taxonomy/tag pairs), so Spark never infers a schema over 12 GB of JSON; every leaf, numbers included, is read as a string (Spark keeps the JSON number's text), so typing happens explicitly afterwards. It then checks that the row count equals the manifest's `total_rows`. A line that fails to parse stops the job.

## Silver tables

Every table also has `dup_count INT` and `is_duplicate BOOLEAN` (see Duplicates). Counts are from the latest run. The generated, always-current figures are in [step4_cleaning_counts.md](step4_cleaning_counts.md).

| Table | Grain (natural key) | Source | Columns and types |
|---|---|---|---|
| `fsds_sub` | one filing (`adsh`) | FSDS `sub` | `adsh`, `cik` (10-digit string), `cik_int BIGINT`, `name`, `name_normalized`, `sic INT`, business/mailing address (`countryba`, `stprba`, `cityba`, `zipba`, `bas1`, `bas2`, `baph`, `countryma`, ...), `countryinc`, `stprinc`, `ein`, `former`, `changed DATE`, `afs`, `wksi BOOLEAN`, `fye`, `form`, `period DATE`, `fy INT`, `fp`, `filed DATE`, `accepted TIMESTAMP`, `prevrpt BOOLEAN`, `detail BOOLEAN`, `instance`, `nciks INT`, `aciks`, `source_quarter` |
| `fsds_num` | one reported value (`adsh, tag, version, ddate, qtrs, uom, segments, coreg`, FSDS's documented key) | FSDS `num` | `adsh`, `tag`, `version`, `ddate DATE`, `qtrs INT`, `uom`, `segments`, `coreg`, `value DECIMAL(28,4)`, `footnote`, `source_quarter` |
| `stooq_prices` | one ticker-day (`ticker, trade_date`) | Stooq | `ticker` (normalized), `ticker_raw`, `per`, `trade_date DATE`, `time`, `open`/`high`/`low`/`close DOUBLE`, `volume DOUBLE`, `openint BIGINT`, `source_file` |
| `companyfacts_companies` | one company (`cik`) | companyfacts document (top level) | `cik` (10-digit), `cik_int BIGINT`, `entity_name`, `entity_name_normalized`, `taxonomy_count INT`, `tag_count INT`, `fact_count BIGINT` (fact values in the document), `facts_in_scope BIGINT` (of those, values in `companyfacts_facts`) |
| `companyfacts_facts` | one fact value (`cik, taxonomy, tag, unit, accn, period_start, period_end`) | `facts.<taxonomy>.<tag>.units.<unit>[]`, filed ≥ 2025-01-01 | `cik`, `taxonomy`, `tag`, `label`, `unit`, `period_start DATE` (NULL for instant facts), `period_end DATE`, `val DECIMAL(38,6)`, `accn`, `fy INT`, `fp`, `form`, `filed DATE`, `frame` |

`fsds_sub` also gets two derived columns for the Stooq join: `instance_ticker_raw` (the instance file name's text
before the first `-` or `_`, as in the source, e.g. `aapl`) and `instance_ticker` (uppercased, a trailing 8-digit
date removed: `AAPL`, `BFB`, `main20260331_10q_htm.xml` → `MAIN`). Matching it to Stooq is a cross-dataset join and
happens in Step 5. The tables of the earlier design (`edgar_companies`, `edgar_company_tickers`,
`edgar_former_names`, `edgar_filings`, from the EDGAR submissions API) are dropped from the catalog with
`DROP TABLE ... PURGE` at the start of every run (`[silver].dropped_tables`), so Glue lists only current tables.

### Type choices

- **Dates:** FSDS `YYYYMMDD` and Stooq `<DATE>` become `DATE`. companyfacts `start`/`end`/`filed` (`YYYY-MM-DD`) become `DATE`. FSDS `accepted` becomes `TIMESTAMP`.
- **`fsds_sub.accepted` is US Eastern wall-clock time without a zone** (EDGAR's acceptance time, e.g. `2026-04-29 16:06:00.0` for Microsoft's 10-Q, accepted just after the 16:00 close). Spark's `TIMESTAMP` is an instant, so the job parses the text in the session time zone, which is pinned to UTC (`common.py`). The stored value is therefore "16:06 UTC", which is **not** the real instant (that was 20:06 UTC), but its digits are the ET wall-clock time unchanged: `hour(accepted)` = 16 and `date_format(accepted, 'HH:mm')` = `16:06` in any job using the same session setting. Step 5 relies on exactly that (16:00 ET market-close rule) and stores it in gold as `TIMESTAMP_NTZ` (no zone) to make the meaning explicit. Do not convert it to another time zone.
- **`fsds_num.value` → `DECIMAL(28,4)`:** an exact type, so ratios and growth rates in Step 5 carry no float error. FSDS publishes values with 4 decimal places. The job counts any value with a non-zero digit past the 4th decimal (would be rounded), any value in scientific notation, and any value that overflows (becomes NULL). All three counts are 0. About 679k `value`s are NULL in the source itself, which is how FSDS marks a fact without a numeric value.
- **companyfacts `val` → `DECIMAL(38,6)`:** exact, wide enough for the largest values (three integers exceed 64 bits, e.g. `999999999999000000000`) and per-share amounts. The job counts values with a non-zero digit past the 6th decimal and values in scientific notation (see the counts file).
- **Prices → `DOUBLE`, volume → `DOUBLE`:** Stooq prices are split-adjusted floats, and volumes have fractional parts after adjustment (e.g. `371968.57`), so they are not integers.
- **0/1 flags → `BOOLEAN`** (`wksi`, `prevrpt`, `detail`). **Codes stay strings** (`fye`, `ein`, zips, `accn`, `frame`) because their leading zeros and format matter.
- **Blank → NULL:** every string is trimmed, and empty strings become NULL (e.g. `segments`, `coreg`, `footnote`). Country and state codes, `form`, `fp`, and `afs` are uppercased.
- **Cast checks:** for every non-string column, the job counts non-blank source values that failed to parse (became NULL); see the counts file.

### Normalization of join keys

| Key | Rule | Where |
|---|---|---|
| CIK | Trim, cast to `BIGINT` (`cik_int`), left-pad to a 10-digit string (`cik`). FSDS CIKs are never zero-padded in the source (all 26,703 padded here). companyfacts' JSON `cik` is a number in most documents, a **string** in 1,558 (1,492 of them already zero-padded to 10 digits) and **missing** in 2 (CIK 0001786835 and 0001790169); a missing one is taken from `_id` (the seed file name). | `fsds_sub`, `companyfacts_*` |
| Ticker | Stooq: trim, uppercase, strip the `.US` suffix, convert class separators `.` and `/` to `-` (`BRK.B` → `BRK-B`), and convert the preferred-share form `JPM_D` / `DCOM_` to `JPM-PD` / `DCOM-P`; raw value kept in `ticker_raw`. FSDS: `instance_ticker` from the instance file name (above). | `stooq_prices`, `fsds_sub` |
| Company names | `name_normalized` / `entity_name_normalized` = Unicode NFKD, drop combining marks (diacritics: `É` → `E`), collapse whitespace, trim, uppercase. Spark has no built-in unaccent, so this is a small Python UDF using `unicodedata`. | `fsds_sub`, `companyfacts_companies` |
| ZIP codes | For US addresses (`country = 'US'`), a 4-digit ZIP or 4+4 ZIP+4 gets its lost leading zero back (`6300` → `06300`). | `fsds_sub.zipba/zipma` |
| `fye` | A 3-digit `MDD` would be padded to `MMDD`. None occurred. | `fsds_sub` |

Counts are in [step4_cleaning_counts.md](step4_cleaning_counts.md) (normalization fixes). Stooq: all 9,506 raw
tickers had `.US` stripped and 378 preferred tickers were mapped from `_` to `-P`; no two raw Stooq tickers
collapse to the same normalized ticker.

## Flattening and exploding companyfacts

Each document becomes one parent row and many child rows:

- **`companyfacts_companies`:** `cik`, `entityName`, and the document's sizes, computed per document with Spark
  higher-order functions (`aggregate` over `map_values`) without exploding: taxonomies, tags, all fact values
  (`fact_count`) and the values in scope (`facts_in_scope`).
- **`companyfacts_facts`:** `explode(facts)` → (taxonomy, tags), `explode(tags)` → (tag, {label, description, units}),
  `explode(units)` → (unit, values[]), `explode(values)` → one row per value. `description` (the tag's long
  definition, identical on every value of the tag) is not carried; it stays in bronze.

**Volume and the scope filter.** All 6,027 documents hold **79,272,079** fact values (2009–2026; `us-gaap` 99.3%,
`dei` 0.4%, then `ifrs-full`, `ffd`, `ecd`, `srt`, ...), measured once by streaming the seed zip, and again by
every run (`fact_count`). Exploding and deduplicating all of them on a laptop Docker VM (the dedupe shuffles every
row once) would take most of the run time and disk for data no question uses. So the table keeps the values with
`filed >= 2025-01-01` (`[silver.companyfacts].min_filed`, equal to `[scope].price_start_date`): every FSDS filing in
scope (filed 2025-10 to 2026-09) is covered, plus nine months before it. That is **14,256,069** values (18%),
about the size of `fsds_num`. A taxonomy filter was measured too and rejected: `dei` + `us-gaap` is 99.6% of the
values, so it would remove almost nothing (`taxonomies = []` keeps all). The filtered values are **counted, not
silently dropped**: values in documents = filtered + exploded, and exploded = rows out + exact duplicates +
collapsed (counts file, and recounted independently by Step 6 with `explode` over the bronze lines).

**One parse per pass.** Spark parses the 12 GB of JSON twice: pass 1 produces the per-document counts (6,027 rows,
cached) and `companyfacts_companies`; pass 2 explodes the in-scope values once into a disk-cached copy that typing,
the normalization counts and the dedupe all read. The exploded count must equal the sum of `facts_in_scope` from
pass 1, or the job fails.

## Duplicates

Both business questions work at the filing level (Q1: a 10-K/10-Q and the returns after it; Q2: a company's latest 10-K with price and fundamentals). A duplicate row would double-count a filing or a price, and silently picking one of two conflicting values would hide a data problem. So the rules are:

1. **Exact duplicates of the raw rows are removed first.** An exact duplicate is a row identical in every source column, compared as the **original strings before any typing or normalization**, ignoring lineage columns (`source_quarter`, `source_file`). The copy with the smallest lineage value is kept. So two rows that differ in any source character (e.g. values that differ only beyond `DECIMAL(28,4)`'s 4th decimal, or Stooq tickers that differ only before normalization) are never merged at this stage. Implementation: before typing, each row gets a 64-bit hash of its raw values (`xxhash64`, positional, NULL-safe), carried through typing; the typed rows are hash-partitioned once on their typed values and aggregated by (typed values, raw hash). That costs one shuffle, like a plain dedupe (a separate dedupe of the raw strings was a second full shuffle of `fsds_num`'s 15M rows and got the container OOM-killed in Docker Desktop's VM). A hash collision could only merge two rows that already have identical typed values; Step 6's exact recount on the raw strings would expose it.
2. **Rows that collapse only after typing are removed next and counted separately** (`collapsed_after_typing`): rows whose raw values differ but whose typed, normalized values are identical (e.g. `1.00001` and `1.00002` both become `1.0000`, or blank vs. NULL). This is 0 in the current data.
3. **Natural-key duplicates are flagged, not removed.** Rows that share the natural key but differ elsewhere are kept with `dup_count` (rows sharing that key) and `is_duplicate = dup_count > 1`. Step 5 can then filter them (`WHERE NOT is_duplicate`) or choose among them on purpose.

| Table | Rows in | Exact raw dups removed | Collapsed after typing | Rows out | Rows flagged (keys) |
|---|---|---|---|---|---|
| `fsds_sub` | 26,703 | 0 | 0 | 26,703 | 0 |
| `fsds_num` | 15,038,040 | 3 | 0 | 15,038,037 | 252 (126 keys) |
| `stooq_prices` | 3,573,628 | 0 | 0 | 3,573,628 | 0 |
| `companyfacts_companies` | 6,027 | 0 | 0 | 6,027 | 0 |
| `companyfacts_facts` | 14,256,069 (of 79,272,079 values; 65,016,010 filed before 2025-01-01 filtered) | 0 | 0 | 14,256,069 | 0 |

- All 126 flagged `fsds_num` keys have two different `value`s for the same key. They are derivative tags (`DerivativeLiabilities...`, `DerivativeAssetFairValueGross...`, `DerivativeAssetNo...`) where a filer reported several amounts that FSDS's key cannot tell apart. None are the revenue, net income, EPS, or share-count tags that Q1/Q2 use, but Step 5 should still exclude `is_duplicate` rows.
- **What is and isn't an independent check.** Rows in = rows out + exact dups removed + collapsed after typing is bookkeeping: each removal is measured as the row count before minus after that step, so the equation always holds by construction and is not evidence on its own. (An earlier version presented `exact_removed = rows_typed − rows_out` as if "in = out + removed" verified something.) The real checks are: the bronze row count equals the manifest; rows after typing/exploding equal the rows left after the raw dedupe (typing loses or adds nothing); the rows written to Iceberg, and again after the orphan-file cleanup, equal rows out; and **Step 6 (`validate.py`) recounts the exact duplicates independently from the bronze files** (grouping the raw strings by every column except the same lineage columns) and fails if that count differs from what silver reports.
- `companyfacts_facts`: no exact duplicates and no natural-key duplicates. In companyfacts each (taxonomy, tag, unit) lists a reported value once per filing (`accn`) and period (`start`, `end`); `frame` is a property of the value (which calendar period it best represents), not part of its identity, so it is not in the key. The raw hash covers every carried field (cik, taxonomy, tag, label, unit and the nine value fields), compared as the JSON text. For `companyfacts_companies` the exact-duplicate test is on whole documents (Step 6 recounts it on the raw JSON lines).
- Other typing details in the counts file: 1,786 `val`s have a non-zero digit past the 6th decimal (ratios and per-share amounts with long fractions, rounded by `DECIMAL(38,6)`), 43,730 are written in scientific notation in bronze (`1e-05`: Python's JSON writer in Step 3 spells small and huge floats that way; same number, parsed exactly), 5,917,286 values are instant facts (no `start`) and 6,688,358 have no `frame`. 250 companyfacts entity names changed with diacritic stripping and 47 had extra whitespace (FSDS names: 0 and 4). 1,502 FSDS instance prefixes had a trailing date removed.
- The generated [step4_cleaning_counts.md](step4_cleaning_counts.md) always has the latest numbers.

## Idempotency

Every table is written with `createOrReplace`, so a rerun replaces the table and never appends. After each write, the job:

- expires old snapshots (`expire_snapshots`, keeping the newest only),
- deletes orphan files older than 1 hour (files under the table location that no snapshot references, such as those left by a run that died mid-write; the 1-hour margin never touches a file another write is still committing), then re-counts the table and fails if the count changed,
- and keeps at most 5 old `metadata.json` files.

Storage therefore stays flat across reruns. Rerun test: two consecutive runs produced identical `step4_cleaning_counts.json` (ignoring timings) and the same number of data and metadata objects per table in `s3://ds4300-lake/warehouse/`; repeated for the companyfacts tables on 2026-12-11 (a `companyfacts`-only run, then a full run: identical counts, 0 orphan files).

## Verification

`spark/jobs/verify_silver.py` checks the following, and every check passed on the latest run:

- every table exists in the catalog;
- row counts match the counts file; rows in = rows out + exact raw dups + collapsed after typing (bookkeeping), and rows after typing = rows after the raw dedupe;
- flagged rows match the counts file, and `dup_count` equals the actual rows per natural key;
- every `cik` matches `^\d{10}$`;
- every `ticker` is uppercase and trimmed, with no `.`, `/`, `_`, or `.US`; every `instance_ticker` is uppercase with no separator;
- `companyfacts_facts`: values in documents = filtered + exploded, and no row was filed before the cutoff;
- the legacy `edgar_*` tables are gone from the catalog.

It also prints spot checks: `AAPL` and `BF-B` have 487 Stooq days each, and the instance tickers of Apple's and Brown-Forman's traced 10-Ks are `AAPL` and `BFB`.

## Run time and resources

The full job takes about 5.7 minutes on a laptop (342 s on 2026-12-11; the companyfacts tables about 4 minutes, of which most is parsing the 12 GB of JSON twice; `fsds_num`'s 15M rows about 1 minute). It runs as `local[4]` with a 3 GB driver heap and peaks at **4.07 GiB** of container memory (companyfacts alone: 3.87 GiB), so it needs roughly that much free in the Docker VM. With the earlier 7.7 GB VM and other projects' containers using ~2.9 GB, the old version was OOM-killed (exit 137) until Mongo was stopped; with a 12 GB VM and Mongo's cache capped at 1 GB (Step 2) it runs alongside Mongo. Never run two Spark stages at once. Iceberg's Arrow-vectorized Parquet reader is turned off (`spark.sql.iceberg.vectorization.enabled=false`) because it segfaulted the JVM (shaded Netty/Arrow) under arm64 Docker. The row reader gives the same results.

## How to run

```bash
docker compose up --build                       # whole pipeline: ... → extract_load → transform
docker compose run --rm --no-deps transform     # only this step (bronze already in S3, floci running)
docker compose run --rm --no-deps transform /opt/spark/bin/spark-submit /app/jobs/silver.py companyfacts   # one dataset
docker compose run --rm --no-deps transform /opt/spark/bin/spark-submit /app/jobs/verify_silver.py  # checks
```

Steps for a partial run are `fsds_sub`, `fsds_num`, `stooq_prices`, and `companyfacts`. A partial run updates only those tables' entries in the counts file. Outputs are written to [step4_cleaning_counts.json](step4_cleaning_counts.json) and [step4_cleaning_counts.md](step4_cleaning_counts.md).

To check the Glue catalog from the host:

```bash
aws --endpoint-url http://localhost:4566 glue get-tables --database-name silver --query 'TableList[].Name'
```
