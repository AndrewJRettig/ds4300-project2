# DS 4300 Project 2: ELT Pipeline

## Step 1: Plan

### 1.1 Datasets

| # | Dataset | Publisher | Format | Key fields |
|---|---|---|---|---|
| A | [Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) | SEC (DERA) | Quarterly zip of tab-delimited files (`sub`, `num`, `tag`, `pre`) | `adsh` (accession #), `cik`, `sic`, `form`, `period`, `fy`, `fp`, `filed`; `num`: `tag`, `ddate`, `qtrs`, `uom`, `value` |
| B | [EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces): `data.sec.gov/submissions/CIK##########.json` | SEC | Nested JSON, one document per company | `cik`, `name`, `tickers[]`, `exchanges[]`, `sic`, `sicDescription`, `stateOfIncorporation`, `formerNames[]`, `filings.recent` (parallel arrays: `accessionNumber[]`, `form[]`, `filingDate[]`, ...) |
| **C** | **Stooq: U.S. Daily Historical Prices** (`d_us_txt.zip`) | **Stooq.com** | Zip of ~13.5k CSV-style `.txt` files, one per ticker | `<TICKER>` (e.g. `AAPL.US`), `<DATE>` (YYYYMMDD), `<OPEN>`, `<HIGH>`, `<LOW>`, `<CLOSE>`, `<VOL>` |

### 1.2 Third dataset record

- **Source:** Stooq.com free bulk database, https://stooq.com/db/h/ → Daily → U.S. (ASCII)
- **Name:** `d_us_txt.zip`: U.S. daily OHLCV prices for NASDAQ, NYSE, and NYSE MKT stocks and ETFs
- **Snapshot:** downloaded 2026-12-11; 603 MB zipped, 2.05 GB unzipped, 13,522 files; prices through 2026-12-10 (split-adjusted)
- **Join key:** **ticker** → `tickers[]` in the EDGAR submissions JSON (dataset B). Dataset B then joins to dataset A on **CIK**.
- **Access note:** the download sits behind a browser JavaScript check, so it can't be scripted. It was downloaded once by hand and will be hosted in S3 for the pipeline and graders (see 1.5).

### 1.3 How the three datasets join

```
 Financial Statement Data Sets (A)          EDGAR Submissions API (B)              Stooq Prices (C)
 sub.cik  (int, no leading zeros)  ──────►  cik  ("0000320193", 10-digit padded)
 sub.adsh ("0000320193-26-000006") ──────►  filings.recent.accessionNumber[]
                                            tickers[]  ("AAPL", "BRK-B")  ──────►  <TICKER> ("AAPL.US", "BRK-B.US")
 sub.filed (filing date)  ───────────────────────────────────────────────────────►  <DATE> (trading day on/after filing)
```

Normalization needed (Step 4):
- **CIK:** cast to string and left-pad to 10 digits with zeros in both A and B.
- **Ticker:** uppercase, trim, strip Stooq's `.US` suffix, and unify class-share separators (`.`, `/`, `-`) to `-`.
- **Dates:** convert `YYYYMMDD` integers/strings to `DATE`; align the filing date to the next trading day when filed on a weekend or holiday.
- **Company names** (descriptive only): trim, case-fold, and strip diacritics.

### 1.4 Business questions (each needs A + B + C)

**Q1. Do earnings results move the stock? For 10-Q and 10-K filings, do companies that report year-over-year growth in revenue and net income earn higher stock returns in the 1, 5, and 30 trading days after the filing date than companies that report declines?**
- A: the filing date, plus revenue and net income for the current and prior-year periods (`num` holds both in the same filing).
- B: maps the filer's CIK to its ticker(s) and exchange; SIC description for grouping by industry.
- C: closing prices on and after the filing date, used to compute forward returns.

**Q2. Which industries look most expensive relative to earnings and sales? As of each company's latest 10-K, what are the price-to-earnings and price-to-sales ratios, and how do they differ by industry (SIC) and listing exchange?**
- A: annual diluted EPS (`EarningsPerShareDiluted`), revenue, and diluted share count (`WeightedAverageNumberOfDilutedSharesOutstanding`; fallback `CommonStockSharesOutstanding`). P/E = price ÷ diluted EPS; P/S = (price × diluted shares) ÷ revenue.
- B: ticker, exchange, and the authoritative SIC description.
- C: closing price on or after the 10-K filing date.

### 1.5 Initial pipeline configuration

**Scope (keeps the data manageable and API calls polite):**
- **A:** 4 quarters, `2025q4`–`2026q3` (one full year of filings, so every filer's 10-K shows up once). About 290 MB zipped, roughly 25k `sub` rows and 16M `num` rows. Only `sub` and `num` are loaded; `pre` and `tag` (presentation layout and tag definitions) aren't needed for the questions.
- **B:** only CIKs that filed a 10-K or 10-Q in scope (about 6–7k companies). Fetched with a declared User-Agent and throttled to ≤5 requests/sec, well under the SEC's 10/sec limit, so one-time seeding takes about 25 minutes. Each company is fetched once.
- **C:** only stock files (ETFs dropped); prices from 2025-01-01 onward.

**Architecture (medallion ELT, all in Docker Compose):**

| Layer | Where | What |
|---|---|---|
| Seed | `s3://<bucket>/seed/` | One-time snapshots of the raw downloads (A zips, B JSON, C zip), so graders don't need to hit the SEC or Stooq and the large files stay out of git. |
| Source systems | **PostgreSQL** container | A: relational, tab-delimited, fixed schema with foreign keys (`sub` ↔ `num` on `adsh`), so a relational DB fits. C: flat tabular time series, also Postgres (separate `prices` schema). |
| | **MongoDB** container | B: nested JSON documents with arrays, so a document store keeps them as-is. |
| Bronze | `s3://<bucket>/raw/<dataset>/<YYYY-MM-DD>/` | Python extractors dump each source table/collection unchanged (Postgres → CSV/Parquet, Mongo → JSON Lines), plus a `_manifest.json` per dataset (source system, extract time, files, row counts). Idempotent: a same-day rerun overwrites that day's prefix instead of appending. |
| Silver | Iceberg tables (Glue catalog, S3 warehouse) | PySpark: explicit schemas, flatten B's JSON, explode `tickers[]`/`exchanges[]`/`filings.recent` into child tables, normalize keys, dedupe (and log counts). |
| Gold | Iceberg tables | `filing_returns` (one row = one 10-K/10-Q filing with growth metrics and forward returns) for Q1; `company_valuation` (one row = one company as of its latest 10-K) for Q2. |
| Serve | Glue Data Catalog + Athena | ≥3 views/saved queries answering Q1 and Q2. |
| Validate | PySpark/Python | Row counts raw → silver → gold, null/unique checks on keys, plus 3 hand-traced records. |

**Planned Docker Compose services:** `postgres`, `mongo`, `bootstrap` (seed S3 → source DBs, then record baseline counts), `extract_load` (sources → bronze), `spark` (silver → gold → validation), and `athena_setup` (Glue/Athena views). They run in order via `depends_on` conditions, so a single `docker compose up` runs everything end to end.

**Tech:** Python 3, `psycopg`, `pymongo`, `boto3`, PySpark with the Iceberg runtime and AWS bundle, and AWS S3, Glue, and Athena. Credentials come from a `.env` file that is not committed.

**Repository layout (planned):**

```
docker-compose.yml        # all services, one `docker compose up`
.env.example              # AWS creds/region, S3 bucket, SEC User-Agent, DB passwords (real .env is git-ignored)
config/pipeline.toml      # scope, source URLs, join keys, XBRL tags (shared by all stages)
planning/                 # Step 1 source profiling script
seed/                     # one-time scripts: download sources → s3://<bucket>/seed/
bootstrap/                # seed in S3 → Postgres / Mongo, then baseline counts
extract_load/             # source DBs → s3://<bucket>/raw/<dataset>/<date>/ + manifests
spark/                    # silver (clean) and gold (curated) Iceberg jobs, validation
athena/                   # Glue registration + view SQL
docs/                     # counts, traces, query results for the slide deck
```

**Configuration:** non-secret settings (quarters, price start date, URLs, join keys, tags) are in [`config/pipeline.toml`](config/pipeline.toml). Secrets go in `.env` (template: [`.env.example`](.env.example)).

### 1.6 Feasibility check (run 2026-12-11 on real data)

Reproduce with `python planning/profile_sources.py --stooq-zip <path>/d_us_txt.zip`. Full output: [docs/step1_profile.md](docs/step1_profile.md).

| Check | Result |
|---|---|
| FSDS `2026q3.zip` | 65 MB zipped; `sub` = 6,516 rows; `num` = 3,905,397 rows (875 MB unzipped). Contains 5,263 10-Q and 344 10-K filings (most 10-Ks are in the Q1 file, so all four quarters are needed). |
| `num` columns | `adsh, tag, version, ddate, qtrs, uom, segments, coreg, value, footnote`. Company-level totals are rows where `segments` and `coreg` are empty. |
| Needed tags present (company-level, 2026q3) | `NetIncomeLoss` 25,693 · `EarningsPerShareDiluted` 18,943 · `WeightedAverageNumberOfDilutedSharesOutstanding` 17,075 · `RevenueFromContractWithCustomerExcludingAssessedTax` 9,085 · `Revenues` 7,301 · `CommonStockSharesOutstanding` 9,112. Revenue needs both tags, coalesced. |
| `dei:EntityCommonStockSharesOutstanding` | Effectively absent from `num` (1 row), so Q2 was switched to the diluted share count. |
| EDGAR submissions JSON (AAPL) | Top-level fields include `tickers[]`, `exchanges[]`, `sic`, `sicDescription`, `formerNames[]`, nested `addresses{mailing,business}`, and `filings.recent` as parallel arrays (`accessionNumber`, `filingDate`, `form`, ...). This covers the flatten-and-explode work in Step 4. |
| Ticker join rate | Of 5,483 CIKs filing a 10-K/10-Q in 2026q3, **5,007 (91%)** have an SEC ticker, and **4,332 (87% of those)** match a Stooq stock file after normalization. Unmatched tickers are mostly OTC/bankrupt names (e.g. `GETYQ`, `KWIK`) that Stooq doesn't carry. This is the expected join-failure explanation for Step 5. |
| Stooq stock files | 9,512 stock files (ETFs excluded), named like `brk-b.us.txt`. Columns: `<TICKER>,<PER>,<DATE>,<TIME>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>,<OPENINT>`. |

### 1.7 Open items / risks
- Confirm the Docker/Spark base setup used in class and match it.
- Stooq prices are split-adjusted, which is fine for returns. Ratios use the price at the filing date, so adjustment drift is small within the 2025–2026 window.
- `num` contains multiple values per tag (segments, co-registrants, different periods). Filter to empty `segments`/`coreg` and the matching `ddate`/`qtrs` (`qtrs=1` for quarterly flows, `4` for annual).
- About 16M `num` rows in Postgres makes bootstrap the slowest step. Use `COPY` instead of row-by-row inserts.
