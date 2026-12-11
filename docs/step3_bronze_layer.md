# Step 3: Extract & Load (Bronze Layer)

## Overview

`extract_load/extract_load.py` copies every source dataset, unchanged, from the source systems into the bronze layer of the lake. The lake is the S3 bucket `ds4300-lake` on **Floci**, the local AWS emulator used in class (`floci` service in `docker-compose.yml`, http://localhost:4566). `boto3` reads the standard AWS env vars (`AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`), which compose sets to Floci's test values, uses path-style addressing, and creates the bucket if it doesn't exist. Floci runs in persistent mode on the `flocidata` volume, so the bucket survives restarts.

| Dataset | Source system | Source object | Bronze location | Format |
|---|---|---|---|---|
| `fsds_sub` | PostgreSQL | `sources.fsds.sub` | `s3://ds4300-lake/raw/fsds_sub/<YYYY-MM-DD>/` | Parquet (snappy) |
| `fsds_num` | PostgreSQL | `sources.fsds.num` | `s3://ds4300-lake/raw/fsds_num/<YYYY-MM-DD>/` | Parquet (snappy), 1M rows per part |
| `stooq_prices` | PostgreSQL | `sources.prices.daily` | `s3://ds4300-lake/raw/stooq_prices/<YYYY-MM-DD>/` | Parquet (snappy), 1M rows per part |
| `edgar_companyfacts` | MongoDB | `edgar.companyfacts` | `s3://ds4300-lake/raw/edgar_companyfacts/<YYYY-MM-DD>/` | JSON Lines, gzip, 75 docs per part (~150 MB of JSON, ~10 MB gzipped) |

Each prefix holds `part-<run id>-00000.<ext>`, `part-<run id>-00001.<ext>`, ... and a `_manifest.json`, where the run id (e.g. `20261211T180839Z-d99cb6`, UTC start time + random suffix) is unique per run. `<YYYY-MM-DD>` is the UTC date of the load. **The manifest defines the load:** every reader (Spark's `bronze_files()` in `spark/jobs/common.py`, used by silver, validate and the traces) reads exactly the files the manifest lists, never every object in the prefix. Bucket, prefix, part sizes, and the dataset list are in `[bronze]` in [`config/pipeline.toml`](../config/pipeline.toml).

## Format choices

- **Postgres tables → Parquet, all columns as strings.** The source columns are all `TEXT` (Step 2), and each one becomes a Parquet `string` column with the same name and order, NULLs kept as NULLs. Nothing is typed, renamed, filtered, or reordered, so the extract is a faithful copy and typing stays in Spark (Step 4). Parquet over CSV because it keeps the NULL vs. empty-string difference without quoting rules, is far smaller (15M `num` rows: 3.2 GB in Postgres vs. 200 MB in Parquet), and Spark reads it natively and in parallel.
- **`fsds_num` and `stooq_prices` are split into parts** of 1,000,000 rows. They are streamed from a server-side cursor in 100k-row batches (one Parquet row group each), so memory stays flat and Spark can read the parts in parallel.
- **Mongo → gzipped JSON Lines, one document per line.** Each document is written exactly as stored (nested objects and arrays intact, `_id` = 10-digit CIK first), as plain compact JSON (`json.dumps`; MongoDB relaxed Extended JSON for any non-JSON BSON type, of which there are none besides the three `Decimal128` integers from Step 2, written back as the original JSON numbers). JSON Lines keeps the nested taxonomy → tag → unit → values structure, whose keys Parquet would force into a fixed schema. Gzip shrinks it about 14× (11.95 GB → 846 MB). `docs_per_part = 75`: the documents average ~2 MB, so a part is ~150 MB of JSON (one Spark task each, since gzip is not splittable; the largest document is 9.3 MB), giving 81 parts that Spark reads 4 at a time. The cursor fetches 8 documents per batch, so memory stays at ~0.5 GB.

## Manifest

Each dataset gets `raw/<dataset>/<date>/_manifest.json` (a copy is also saved locally as [`step3_manifests/<dataset>.json`](step3_manifests/) along with a generated [`summary.md`](step3_manifests/summary.md)). It records:

- `dataset`, `load_date`, `run_id`, `source` (system, database, object), `target` prefix, `format`, `compression`
- `extract_started_at`, `extract_finished_at`, `loaded_at` (UTC)
- `files`: name, object key, row count, and bytes for every part; `file_count`, `total_bytes`, `total_rows`
- `counts`: `source_at_extract`, `step2_baseline` (from `docs/step2_baseline_counts.json`) and its timestamp, `extracted`, `extracted_matches_source`, `extracted_matches_step2_baseline`

## Count verification

- **Source vs. extracted.** For Postgres, the count and the extract run in one `REPEATABLE READ` transaction, so they see the same snapshot. For Mongo, the collection is counted before and after the dump and the run fails if the count changed. If the rows extracted don't equal the source count, that dataset is **not** uploaded (the day's existing objects stay as they were) and the script exits non-zero, which stops `docker compose up`.
- **Read back.** After uploading, the script checks the new files' sizes before writing the manifest, and after the cleanup it lists the prefix and checks it holds exactly the new files, with the same sizes, plus the manifest.
- **Against Step 2.** `bootstrap` regenerates `step2_baseline_counts.json` just before `extract_load` runs, and every manifest compares the extract against it.

### Reconciliation (run of 2026-12-11 into Floci)

| Dataset | Step 2 baseline | Source at extract | Extracted (bronze) | Files | Size | Match |
|---|---|---|---|---|---|---|
| `fsds_sub` | 26,703 | 26,703 | 26,703 | 1 | 2.1 MB | ✅ |
| `fsds_num` | 15,038,040 | 15,038,040 | 15,038,040 | 16 | 200.3 MB | ✅ |
| `stooq_prices` | 3,573,628 | 3,573,628 | 3,573,628 | 4 | 117.2 MB | ✅ |
| `edgar_companyfacts` | 6,027 | 6,027 | 6,027 | 81 | 846.5 MB | ✅ |

Each run extracts whatever the source holds at that moment and compares against the live count, so the check stays valid if the sources change. The latest numbers are always in [`step3_manifests/summary.md`](step3_manifests/summary.md).

An independent check (on an earlier development copy of the same extract) re-read every object: Parquet row totals equal the source, every column is `string`, per-column NULL counts equal the Postgres NULL counts, and every JSON document is identical to its Mongo document.

## Idempotency and failure safety

Rerunning on the same day replaces that day's data and never adds to it, and a run that fails part-way never destroys the previous good load:

1. Extract the dataset to a local temporary staging directory and verify the count against the source. A failure here leaves the bucket untouched.
2. Upload the new parts under run-unique names (`part-<run id>-NNNNN`), so no existing object is overwritten, and check their sizes. The old manifest still points at the old files, which are still there, so readers keep seeing the previous complete load.
3. Replace `_manifest.json` with the new one, listing only the new files. This single `PUT` switches readers to the new load.
4. Delete every object in the prefix that the new manifest doesn't list: the previous run's parts and any leftovers of failed runs. Then list the prefix and confirm it holds exactly the new files plus the manifest.

A crash between steps 2 and 3 leaves unlisted part files in the prefix; readers ignore them because they read only the manifest's files, and the next run's step 4 deletes them. (The earlier version deleted the day's manifest and objects *before* uploading, so a same-day failure left the day with no load at all.)

Tests on 2026-12-11 (Floci), after the change:

| Test | Result |
|---|---|
| Same-day rerun of all 4 datasets (first design, with `edgar_submissions`) | Each prefix again holds exactly its manifest's files plus `_manifest.json`; row counts and bytes unchanged; the previous run's parts were deleted (no duplicates). |
| Same-day rerun after the redesign (2026-12-11) | `fsds_sub`, `fsds_num`, `stooq_prices` again 1 / 16 / 4 parts with unchanged rows, and the previous run's 1 / 16 / 4 parts removed; `edgar_companyfacts` (first load) 81 parts, 6,027 documents. |
| Stray object `part-leftover-from-failed-run-00000.parquet` planted in `raw/fsds_sub/2026-12-11/` | Deleted by the next run (2 superseded objects removed: the stray and the previous part). |
| Simulated crash of `fsds_sub` after the upload, before the manifest write (boto3 `put_object` patched to fail on `_manifest.json`) | Exit non-zero; the prefix held the old manifest + its intact part (still a complete, readable load) and one unlisted new part. The next run removed the unlisted part. |

A run on a new day writes a new date prefix and leaves earlier days alone.

## How to run

```bash
docker compose up --build             # postgres, mongo, floci → bootstrap → extract_load
```

Run only this step (sources already loaded), optionally for some datasets:

```bash
docker compose run --rm extract_load
docker compose run --rm extract_load python extract_load.py fsds_sub edgar_companyfacts
```

List the bucket with the AWS CLI pointed at Floci (as in class):

```bash
export AWS_ENDPOINT_URL=http://localhost:4566 AWS_DEFAULT_REGION=us-east-1 AWS_ACCESS_KEY_ID=000000000000 AWS_SECRET_ACCESS_KEY=test
aws s3 ls --recursive s3://ds4300-lake/raw/
```

or without installing the CLI: `docker compose run --rm --no-deps extract_load python -c "import boto3; [print(o['Key']) for o in boto3.client('s3').list_objects_v2(Bucket='ds4300-lake', Prefix='raw/')['Contents']]"`.

A full extract into Floci takes about 4.5 minutes (`edgar_companyfacts` about 230 s: decoding, re-encoding and gzipping 12 GB of JSON in one Python process; `fsds_num` about 35 s). Peak memory 0.47 GiB.

The redesign of 2026-12-11 replaced `edgar_submissions` with `edgar_companyfacts`. The old `raw/edgar_submissions/`
prefix was deleted from the bucket, and `write_summary()` lists only the datasets in `[bronze.datasets]`.
