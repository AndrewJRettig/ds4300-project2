# DS 4300 Project 2: SEC Filings and Stock Prices ELT Pipeline

An ELT pipeline that joins three public datasets to answer two questions:

1. **Do earnings results move the stock, and does it depend on size?** Do companies reporting year-over-year growth in revenue and net income on a 10-K/10-Q earn higher 1-, 5-, and 30-trading-day returns after the filing, and is the effect different for small vs. large companies?
2. **Which industries look most expensive?** P/E and P/S ratios by industry (SIC) and exchange, as of each company's latest 10-K.

| Dataset | Source | Source system |
|---|---|---|
| SEC Financial Statement Data Sets (2025q4–2026q3) | sec.gov | PostgreSQL |
| SEC EDGAR companyfacts API (6,027 companies) | data.sec.gov | MongoDB |
| Stooq U.S. daily stock prices (third dataset) | stooq.com | PostgreSQL |

companyfacts joins the Financial Statement Data Sets on **CIK** (and accession number, for each filing's cover-page
shares outstanding). Stooq joins the Financial Statement Data Sets on a **ticker derived from `sub.instance`**, the
XBRL instance file name (`aapl-20250927_htm.xml` → `AAPL`).

The full design, decisions, and per-step documentation are in [project.md](project.md).

## For graders: quick start

- **Shared data folder:** https://drive.google.com/drive/folders/14pFdDClmlQF-T9ViSzEjFLWLavgvHqPH. It holds the 3 source archives (about 1.76 GB). Nothing to download by hand: the `seed` service fetches them into `data/seed/` and verifies their checksums. If the automatic download fails, see [Seed data](#seed-data).
- **No API keys, AWS account, or `.env` file needed.** "AWS" is the class's Floci emulator, started by Compose.
- **Docker Desktop with at least 10 GB of memory** (12 GB recommended; Settings → Resources) and about 30 GB of free disk.

```bash
docker compose up -d --build   # runs the whole pipeline, source-system setup included (~25 min with the download)
docker compose wait serve      # waits for the last stage; prints 0 when every stage succeeded
docker compose ps -a           # every stage "Exited (0)"; postgres, mongo, floci stay running
```

Then check the results, which the run writes to `docs/`:

| Step | Look at | Expect |
|---|---|---|
| 2. Source systems | `docs/step2_baseline_counts.md` | 26,703 filings, 15,038,040 numeric facts, 3,573,628 price rows (Postgres); 6,027 companyfacts documents (Mongo) |
| 3. Bronze | `docs/step3_manifests/summary.md` | 4 datasets in `s3://ds4300-lake/raw/<dataset>/<date>/`, extracted counts = source = baseline (all ✅) |
| 4. Silver | `docs/step4_cleaning_counts.md` | 5 Iceberg tables; duplicates removed or flagged, with counts; 0 type-cast failures |
| 5. Gold | `docs/step5_join_counts.md` | `gold.filing_returns` 13,394 rows, `gold.company_valuation` 3,322; every join failure counted, with a reason |
| 6. Validation | `docs/step6_validation.md`, `docs/step6_trace_walkthrough.md` | **Result: PASS (0 failures)**; 3 records traced from source to gold |
| 7. Athena | `docs/step7_query_results.md`, `docs/step7_athena.md` | 7 saved queries with results; answers to both questions |

The `docs/` files in the repo come from the reference run on 2026-12-11. A new run rewrites them with the same counts and new timestamps.
To browse the lake, open the Floci console at http://localhost:4566/_floci/ui (region `us-east-1`); see [Inspecting the lake](#inspecting-the-lake) for CLI commands.

## Architecture

```
data/seed ─► seed ─► bootstrap ─► postgres + mongo ─► extract_load ─► S3 raw/ (bronze)
                                                                          │
   serve (Athena) ◄─ validate ◄─ integrate (gold Iceberg) ◄─ transform (silver Iceberg)
```

"AWS" is **Floci** (`floci/floci:2.6.0`), the local AWS emulator used in class. It provides S3 (bucket `ds4300-lake`), the Glue Data Catalog (Iceberg tables in databases `silver` and `gold`), and Athena, all at http://localhost:4566. No AWS account is needed.

## Requirements

- Docker Desktop with **at least 10 GB of memory** for the VM (Settings → Resources; 12 GB recommended) and about **30 GB of free disk** (the companyfacts JSON is 12 GB uncompressed; Mongo, S3 and Spark's spill each hold a copy in some form). Mongo's cache is capped at 1 GB (`--wiredTigerCacheSizeGB 1`) so it leaves room for Spark; the largest Spark stage (`transform`) peaks at about 4–5 GB.
- Internet access on the first run, to download the seed data (about 1.76 GB) and Floci's Athena engine image.
- Floci's Athena starts its own query container, so the `floci` service mounts the Docker socket (`/var/run/docker.sock`).

## Run it

```bash
docker compose up --build
```

That single command runs everything in order, each stage waiting for the previous one to succeed:

| # | Service | What it does |
|---|---|---|
| 1 | `seed` | Downloads the seed archives from the mirror into `data/seed/` and verifies their checksums. Skipped if the data is already there. It never contacts the SEC or Stooq. |
| 2 | `postgres`, `mongo`, `floci` | Source databases and the local AWS. |
| 3 | `bootstrap` | Loads the seed files into Postgres/Mongo and writes `docs/step2_baseline_counts.*`. |
| 4 | `extract_load` | Copies each source unchanged to `s3://ds4300-lake/raw/<dataset>/<date>/` with a `_manifest.json`. |
| 5 | `transform` | Spark: raw → typed, normalized, deduplicated Iceberg tables (`silver.*`). |
| 6 | `integrate` | Spark: joins the three datasets into the curated tables `gold.filing_returns` and `gold.company_valuation`. |
| 7 | `validate` | Reconciles counts raw → clean → curated, checks keys, traces 3 records, and fails on any problem. |
| 8 | `serve` | Saves the 7 queries in `athena/queries/` as Athena named queries (deleting saved queries whose file is gone), runs them on Floci's Athena, and writes `docs/step7_query_results.md`. |

A run from empty volumes takes about 20–25 minutes plus the first download (most of it is reading, copying and exploding the 12 GB of companyfacts JSON: bootstrap ~4 min, extract_load ~5 min, transform ~6 min, validate ~5.5 min). Every stage is idempotent: rerunning replaces each layer instead of appending to it. To start completely fresh: `docker compose down -v && docker compose up --build`.

When `serve` exits 0, the results are in `docs/`:

- `step7_athena.md` and `step7_query_results.md`: the business-question answers and Athena query results

- `step6_validation.md`: count reconciliation and key checks (PASS/FAIL)
- `step6_traces.md` and `step6_trace_walkthrough.md`: the three record traces
- `step5_join_counts.md`: join failures on each side, with reasons
- `step3_manifests/summary.md`: what was extracted to S3

### Inspecting the lake

With the AWS CLI pointed at Floci:

```bash
export AWS_ENDPOINT_URL=http://localhost:4566 AWS_DEFAULT_REGION=us-east-1 \
       AWS_ACCESS_KEY_ID=000000000000 AWS_SECRET_ACCESS_KEY=test
aws s3 ls --recursive s3://ds4300-lake/raw/
aws glue get-tables --database-name gold --query 'TableList[].Name'
```

## Seed data

The source files are too large for git (about 1.76 GB compressed), so a one-time snapshot is hosted on Google Drive and downloaded automatically by the `seed` service (about 1 minute). Each file's size and SHA-256 is checked, so every run uses exactly the data in the report. Links and checksums are in [`config/seed_mirror.toml`](config/seed_mirror.toml).

| File | Size | Contents |
|---|---|---|
| [`fsds.tar`](https://drive.google.com/file/d/1FASWUVpbyCwHZUc7kgAHT-0tigwdccjt/view) | 277 MB | SEC Financial Statement Data Sets, 2025q4–2026q3 |
| [`companyfacts.zip`](https://drive.google.com/file/d/1awF3pAyMG7ZeHGqEg2JQ4c6nNz5urpR1/view) | 849 MB | EDGAR companyfacts JSON (`CIK##########.json`) for the 6,027 in-scope companies that have XBRL facts (11.95 GB unzipped; read straight from the zip) |
| [`d_us_txt.zip`](https://drive.google.com/file/d/11CH8RBAQ9IQJdo0E9fnU7YNqoTvkkn5u/view) | 632 MB | Stooq U.S. daily prices (snapshot of 2026-12-11) |

**If the automatic download fails** (for example, Google Drive's download quota), download the three files in a browser into `data/seed_dist/` and run `docker compose up` again. The `seed` service uses files already there once their checksums match.

To rebuild the seed from the original sources instead (maintainers only, done once):

1. Download `d_us_txt.zip` by hand from https://stooq.com/db/h/ (Daily → U.S. → ASCII). The site requires a browser.
2. `cp .env.example .env` and set `SEC_USER_AGENT` to a contact email (SEC fair-access policy).
3. `python3 seed/fetch_sources.py --stooq-zip ~/Downloads/d_us_txt.zip`. This makes 4 FSDS downloads and one download of the SEC's bulk `companyfacts.zip` (~1.4 GB), then keeps only the companies that filed a 10-K/10-Q in the FSDS quarters.
4. `python3 seed/package_seed.py` builds `data/seed_dist/` and updates the checksums, ready to upload to the mirror.

## Repository layout

```
docker-compose.yml     all services; one `docker compose up`
config/                pipeline.toml (scope, keys, tags, layer settings), seed_mirror.toml
seed/                  one-time source download, packaging, and the `seed` service script
bootstrap/             seed → Postgres/Mongo + baseline counts            (Step 2)
extract_load/          sources → S3 raw/ + manifests                       (Step 3)
spark/jobs/            silver.py (Step 4), gold.py (Step 5), validate.py + trace_records.py (Step 6)
athena/                serve.py + queries/*.sql: saved Athena queries                (Step 7)
planning/              Step 1 source profiling (history: written for the first design; not used by the pipeline)
docs/                  per-step documentation and generated counts/results
```
