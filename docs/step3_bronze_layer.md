# Step 3: Extract and Load (Bronze Layer)

`extract_load/extract_load.py` copies every source dataset unchanged into the bronze layer, the S3 bucket `ds4300-lake` on Floci (http://localhost:4566). `boto3` reads the standard `AWS_*` variables, which Compose sets to Floci's test values, and creates the bucket if needed.

| Dataset | Source | Bronze location | Format |
|---|---|---|---|
| `fsds_sub` | Postgres `fsds.sub` | `s3://ds4300-lake/raw/fsds_sub/<YYYY-MM-DD>/` | Parquet (snappy) |
| `fsds_num` | Postgres `fsds.num` | `s3://ds4300-lake/raw/fsds_num/<YYYY-MM-DD>/` | Parquet (snappy), 1M rows per part |
| `stooq_prices` | Postgres `prices.daily` | `s3://ds4300-lake/raw/stooq_prices/<YYYY-MM-DD>/` | Parquet (snappy), 1M rows per part |
| `edgar_companyfacts` | Mongo `edgar.companyfacts` | `s3://ds4300-lake/raw/edgar_companyfacts/<YYYY-MM-DD>/` | JSON Lines, gzip, 75 documents per part |

`<YYYY-MM-DD>` is the UTC load date. Each prefix holds `part-<run id>-NNNNN.<ext>` files and a `_manifest.json`. Every reader (`bronze_files()` in `spark/jobs/common.py`) reads exactly the files the manifest lists, never every object in the prefix. Settings are under `[bronze]` in [`config/pipeline.toml`](../config/pipeline.toml).

## Formats

The Postgres tables become Parquet with every column as a string, in the same names and order, NULLs kept. Nothing is typed or filtered, so typing stays in Step 4. We picked Parquet over CSV because it keeps NULL distinct from the empty string without quoting rules, is much smaller (15M `num` rows: 3.2 GB in Postgres, 200 MB in Parquet), and Spark reads it in parallel. The two large tables are streamed from a server-side cursor and split into 1M-row parts.

Mongo documents become gzipped JSON Lines, one document per line, written exactly as stored. JSON keeps the nested taxonomy/tag/unit/values structure, whose data-valued keys Parquet would force into a fixed schema. Gzip shrinks it about 14x (11.95 GB to 846 MB). With documents averaging ~2 MB, 75 per part gives 81 parts of ~150 MB of JSON, one Spark task each.

## Manifest

Each dataset gets `raw/<dataset>/<date>/_manifest.json`, with a local copy in [`step3_manifests/`](step3_manifests/) and a generated [`summary.md`](step3_manifests/summary.md). It records the dataset, load date, run id, source system and object, target prefix, format and compression; the extract start/finish and load times; every file with its key, row count and bytes, plus totals; and the counts `source_at_extract`, `step2_baseline`, `extracted`, `extracted_matches_source` and `extracted_matches_step2_baseline`.

## Count check

For Postgres, the count and the extract run in one `REPEATABLE READ` transaction so they see the same snapshot. For Mongo, the collection is counted before and after the dump and the run fails if it changed. If the extracted rows differ from the source count, the dataset is not uploaded and the script exits non-zero, which stops `docker compose up`. After uploading, the script lists the prefix and checks it holds exactly the new files with the expected sizes. Each manifest also compares against the Step 2 baseline.

| Dataset | Step 2 baseline | Source at extract | Extracted | Files | Size |
|---|---|---|---|---|---|
| `fsds_sub` | 26,703 | 26,703 | 26,703 | 1 | 2.1 MB |
| `fsds_num` | 15,038,040 | 15,038,040 | 15,038,040 | 16 | 200.3 MB |
| `stooq_prices` | 3,573,628 | 3,573,628 | 3,573,628 | 4 | 117.2 MB |
| `edgar_companyfacts` | 6,027 | 6,027 | 6,027 | 81 | 846.5 MB |

All four match. We also re-read every object once on a development copy: Parquet row totals and per-column NULL counts equal Postgres, every column is `string`, and every JSON document is identical to its Mongo document.

## Idempotency

A same-day rerun replaces that day's data, and a run that fails partway never destroys the previous good load:

1. Extract to a local staging directory and check the count. A failure here leaves the bucket untouched.
2. Upload the new parts under run-unique names, so nothing existing is overwritten. The old manifest still points at the old files.
3. Replace `_manifest.json`. This single PUT switches readers to the new load.
4. Delete every object in the prefix that the new manifest doesn't list, then confirm the prefix holds exactly the new files plus the manifest.

A run on a new day writes a new date prefix and leaves earlier days alone. Tests on 2026-12-11:

| Test | Result |
|---|---|
| Same-day rerun (after the redesign) | `fsds_sub`, `fsds_num`, `stooq_prices` again held 1 / 16 / 4 parts with unchanged row counts, and the previous run's parts were deleted, so no duplicates. `edgar_companyfacts` (its first load) had 81 parts, 6,027 documents |
| Stray object `part-leftover-from-failed-run-00000.parquet` planted in `raw/fsds_sub/2026-12-11/` | Deleted by the next run |
| Simulated crash after upload, before the manifest write | Exit non-zero; the old manifest and its part were intact and readable; the next run removed the unlisted new part |

## How to run

```bash
docker compose run --rm extract_load
docker compose run --rm extract_load python extract_load.py fsds_sub edgar_companyfacts
```

The second form extracts only the named datasets. A full extract takes about 4.5 minutes (companyfacts about 230 s) with a peak of 0.47 GiB of memory.
