# DS 4300 Project 2: ELT Pipeline

## Step 1: Plan

### 1.1 Datasets

| # | Dataset | Publisher | Format | Key fields |
|---|---|---|---|---|
| A | [Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) | SEC (DERA) | Quarterly zip of tab-delimited files (`sub`, `num`, `tag`, `pre`) | `adsh` (accession #), `cik`, `sic`, `form`, `period`, `fy`, `fp`, `filed`; `num`: `tag`, `ddate`, `qtrs`, `uom`, `value` |
| B | [EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces): **companyfacts**, `data.sec.gov/api/xbrl/companyfacts/CIK##########.json` | SEC | Nested JSON, one document per company: every XBRL fact the company has filed | `cik` (integer), `entityName`, `facts.<taxonomy>.<tag>` (`dei`, `us-gaap`, ...; ~12k distinct tags) → `label`, `description`, `units.<unit>[]` → `{start, end, val, accn, fy, fp, form, filed, frame}` |
| **C** | **Stooq: U.S. Daily Historical Prices** (`d_us_txt.zip`) | **Stooq.com** | Zip of ~13.5k CSV-style `.txt` files, one per ticker | `<TICKER>` (e.g. `AAPL.US`), `<DATE>` (YYYYMMDD), `<OPEN>`, `<HIGH>`, `<LOW>`, `<CLOSE>`, `<VOL>` |

### 1.2 Third dataset record

- **Source:** Stooq.com free bulk database, https://stooq.com/db/h/ → Daily → U.S. (ASCII)
- **Name:** `d_us_txt.zip`: U.S. daily OHLCV prices for NASDAQ, NYSE, and NYSE MKT stocks and ETFs
- **Snapshot:** downloaded 2026-12-11; 603 MB zipped, 2.05 GB unzipped, 13,522 files; prices through 2026-12-10 (split-adjusted)
- **Join key:** **ticker**, joined directly to dataset A: the ticker is derived from FSDS `sub.instance`, the XBRL instance file name, which filers conventionally start with their ticker (`aapl-20250927_htm.xml` → `AAPL`, `bfb-20260430_htm.xml` → `BFB` → Stooq `BF-B`). Matched to Stooq's normalized tickers exactly, else after removing Stooq's `-` class separator. (Until 2026-12-11 the join went through the EDGAR submissions API's `tickers[]`; see 1.6.)
- **Access note:** the download sits behind a browser JavaScript check, so it can't be scripted. It was downloaded once by hand and is kept in the git-ignored `data/seed/` folder (see 1.5).

### 1.3 How the three datasets join

```
 EDGAR companyfacts (B)                       Financial Statement Data Sets (A)                Stooq Prices (C)
 _id "0000320193" / cik 320193  ◄── cik ───  sub.cik  (int, no leading zeros)
 facts.dei.EntityCommonStockSharesOutstanding
   .units.shares[].accn  ◄────────── adsh ──  sub.adsh ("0000320193-25-000079")
                                             sub.instance ("aapl-20250927_htm.xml")
                                               → prefix "AAPL" ─────────── ticker ─────────►  <TICKER> ("AAPL.US" → "AAPL";
                                                                                                "BF-B.US" → "BF-B" ≙ "BFB")
                                             sub.accepted / filed ──────── date ──────────►  <DATE> (trading day on/after)
```

Both B and C join to A (the hub): B on CIK (and accession number for the per-filing cover-page share count), C on
the ticker derived from A's own `instance` field.

Normalization needed (Step 4):
- **CIK:** cast to string and left-pad to 10 digits with zeros in A and B (B's JSON has an integer `cik`; its file name / `_id` is already padded).
- **Ticker:** Stooq: uppercase, trim, strip the `.US` suffix, unify class-share separators (`.`, `/`, `-`) to `-`. FSDS: the instance file name's text before the first `-` or `_`, uppercased, a trailing 8-digit date removed (`main20260331_10q_htm.xml` → `MAIN`). Matched exactly, else to the Stooq ticker whose `-`-free form equals the prefix.
- **Dates:** convert `YYYYMMDD` integers/strings (A, C) and ISO dates (B) to `DATE`; align the filing date to the next trading day when filed on a weekend or holiday.
- **Company names** (descriptive only): trim, case-fold, and strip diacritics.

### 1.4 Business questions (each needs A + B + C)

**Q1. Do earnings results move the stock, and does it depend on company size? For 10-Q and 10-K filings, do companies that report year-over-year growth in revenue and net income earn higher stock returns in the 1, 5 and 30 trading days after the filing date than companies that report declines, and is that effect different for small vs. large companies?**
- A: the filing date, plus revenue and net income for the current and prior-year periods (`num` holds both in the same filing); the ticker (from `sub.instance`) and industry (`sub.sic`).
- B: the filing's cover-page shares outstanding (`dei:EntityCommonStockSharesOutstanding` with `accn` = the filing's `adsh`), which with the price gives the market cap at filing and the size bucket (small < $2B, mid $2–10B, large ≥ $10B).
- C: closing prices before and after the filing date, used for the forward returns and the market cap.

**Q2. Which industries look most expensive relative to earnings and sales? As of each company's latest 10-K, what are the price-to-earnings and price-to-sales ratios, and how do they differ by industry (SIC) and listing exchange?**
- A: annual diluted EPS (`EarningsPerShareDiluted`), revenue, the industry (`sub.sic` → SIC major group and division), and a fallback share count (`WeightedAverageNumberOfDilutedSharesOutstanding`, else `CommonStockSharesOutstanding`). P/E = price ÷ diluted EPS.
- B: the 10-K's cover-page shares outstanding for the market cap: P/S = (price × shares) ÷ revenue.
- C: closing price on or after the 10-K filing date, and the listing exchange (the Stooq folder: NASDAQ, NYSE, NYSE MKT).

### 1.5 Initial pipeline configuration

**Scope (keeps the data manageable and API calls polite):**
- **A:** 4 quarters, `2025q4`–`2026q3` (one full year of filings, so every filer's 10-K shows up once). About 290 MB zipped, roughly 25k `sub` rows and 16M `num` rows. Only `sub` and `num` are loaded; `pre` and `tag` (presentation layout and tag definitions) aren't needed for the questions.
- **B:** only CIKs that filed a 10-K or 10-Q in scope (6,028 companies; 6,027 have a companyfacts document). Taken from the SEC's bulk `companyfacts.zip` (one request with a declared User-Agent instead of ~6,000 API calls), so each document is exactly the API's response. 849 MB zipped, 11.95 GB of JSON.
- **C:** only stock files (ETFs dropped); prices from 2025-01-01 onward.

**Architecture (medallion ELT, all in Docker Compose):**

| Layer | Where | What |
|---|---|---|
| Seed | `data/seed/` (git-ignored) | One-time snapshots of the raw downloads (A zips, B `companyfacts.zip`, C zip) made by `seed/fetch_sources.py`, so `docker compose up` never hits the SEC or Stooq and the large files stay out of git. |
| Source systems | **PostgreSQL** container | A: relational, tab-delimited, fixed schema with foreign keys (`sub` ↔ `num` on `adsh`), so a relational DB fits. C: flat tabular time series, also Postgres (separate `prices` schema). |
| | **MongoDB** container | B: nested JSON documents (taxonomy → tag → unit → array of values), so a document store keeps them as-is. |
| Bronze | **S3 on Floci** (local AWS emulator): `s3://ds4300-lake/raw/<dataset>/<YYYY-MM-DD>/` | Python extractors dump each source table/collection unchanged (Postgres → Parquet, Mongo → gzipped JSON Lines), plus a `_manifest.json` per dataset (source system, extract time, files, row counts). Idempotent: a same-day rerun overwrites that day's prefix instead of appending. |
| Silver | Iceberg tables (Glue Data Catalog on Floci, S3 warehouse `s3://ds4300-lake/warehouse/`) | PySpark: explicit schemas, flatten B's JSON into a company table and explode its facts into a fact-value table, derive the ticker from A's instance file name, normalize keys, dedupe (and log counts). |
| Gold | Iceberg tables | `filing_returns` (one row = one 10-K/10-Q filing with growth metrics and forward returns) for Q1; `company_valuation` (one row = one company as of its latest 10-K) for Q2. |
| Serve | Glue Data Catalog + Athena (on Floci) | ≥3 views/saved queries answering Q1 and Q2. |
| Validate | PySpark/Python | Row counts raw → silver → gold, null/unique checks on keys, plus 3 hand-traced records. |

**Planned Docker Compose services:** `postgres`, `mongo`, `floci` (local AWS: S3, Glue, Athena), `bootstrap` (`data/seed/` → source DBs, then record baseline counts), `extract_load` (sources → bronze), `transform` (bronze → silver Iceberg tables, Step 4), later Spark stages for gold and validation, and `athena_setup` (Glue/Athena views). They run in order via `depends_on` conditions, so a single `docker compose up` runs everything end to end.

**Tech:** Python 3, `psycopg`, `pymongo`, `pyarrow`, `boto3`, PySpark with the Iceberg runtime and AWS bundle, and S3, Glue, and Athena provided locally by **Floci** (`floci/floci:2.6.0`, the AWS emulator used in class, at http://localhost:4566). The AWS settings default to Floci's test credentials in `docker-compose.yml`; `.env` (not committed) can override them.

**Repository layout (planned):**

```
docker-compose.yml        # all services, one `docker compose up`
.env.example              # SEC User-Agent, DB passwords, optional AWS/Floci overrides (real .env is git-ignored)
config/pipeline.toml      # scope, source URLs, join keys, XBRL tags (shared by all stages)
planning/                 # Step 1 source profiling script
seed/                     # one-time download of sources → data/seed/
bootstrap/                # data/seed/ → Postgres / Mongo, then baseline counts
extract_load/             # source DBs → s3://ds4300-lake/raw/<dataset>/<date>/ (Floci) + manifests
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

**Redesign of 2026-12-11 (dataset B and the third-dataset join).** The checks above were run for the first design,
in which dataset B was the EDGAR **submissions** API and Stooq joined to FSDS *through* B's `tickers[]` (A → B on CIK,
B → C on ticker). The assignment's pair #2 is FSDS + the EDGAR **companyfacts** API, and the third dataset must join
to one of the original two directly, so B was replaced by companyfacts and C now joins A on a ticker derived from
A's own `sub.instance` field. The numbers above are kept as history. Measured for the new design (seed data of
2026-12-11):

| Check | Result |
|---|---|
| companyfacts documents | 6,027 of the 6,028 in-scope CIKs (CIK 0001953940 has no XBRL facts); 11.95 GB of JSON, largest 9.3 MB (Mongo's limit is 16 MB). |
| Fact values (exploded) | 79.3M in total (2009–2026, 12,384 distinct taxonomy/tag pairs, `us-gaap` 99.3%); 14.3M filed on/after 2025-01-01, the scope of `silver.companyfacts_facts`. |
| Cover-page shares | `dei:EntityCommonStockSharesOutstanding` exists for 19,070 of the in-scope FSDS filings' accession numbers (by `accn`). |
| Ticker from `sub.instance` | 3,443 of 6,028 companies' latest filing prefix matches a Stooq ticker (3,439 exactly, 4 after removing `-`, e.g. `BFB` → `BF-B`); 3,486 have a match in some filing. Of those with an SEC ticker, 98.7% agree with the SEC's (45 conflicts, mostly a subsidiary or an unrelated filer using another company's ticker as its file prefix). The submissions route matched 4,394. |
| Shared prefixes | 71 tickers are claimed by 150 companies (parent and operating partnership, successor registrants, coincidental abbreviations such as Alliance Laundry `all-`); gold keeps the company with the most filings naming the ticker, then the lowest CIK (right in 56 of 68 cases checked against SEC tickers). |

### 1.7 Open items / risks
- Confirm the Docker/Spark base setup used in class and match it.
- Stooq prices are split-adjusted (as of the 2026-12-10 snapshot). That is fine for returns, since both ends of a return window are on the same adjusted basis. It is **not** fine for ratios: the 10-K's EPS and share count are as filed, so a split after the 10-K puts P/E and market cap off by the split ratio (resolved in Step 5: a split is detected when a later filing re-reports one of the 10-K's share counts multiplied by a split ratio, and EPS/shares are restated, e.g. Piper Sandler 4:1 moved P/E from 4.9 to 19.8). Stooq also back-adjusts for dividends and spin-offs (e.g. SITE Centers priced ~$0.75 after its liquidating distributions); those are not corrected, and neither is a split after a company's last in-scope filing. Both give an absurdly low P/E and are caught by the `pe_extreme` floor (P/E < 1).
- `num` contains multiple values per tag (segments, co-registrants, different periods). Filter to empty `segments`/`coreg` and the matching `ddate`/`qtrs` (`qtrs=1` for quarterly flows, `4` for annual).
- About 16M `num` rows in Postgres makes bootstrap the slowest step. Use `COPY` instead of row-by-row inserts.
- Floci emulates AWS; confirm in Step 7 that its Athena can query Iceberg tables registered in its Glue catalog.

## Step 2: Source Systems

See [docs/step2_source_systems.md](docs/step2_source_systems.md) (system choices and reasons) and [docs/step2_baseline_counts.md](docs/step2_baseline_counts.md) (baseline counts, generated by `bootstrap`).

## Step 3: Extract & Load (Bronze)

See [docs/step3_bronze_layer.md](docs/step3_bronze_layer.md) (formats, idempotency, count reconciliation, how to run) and [docs/step3_manifests/summary.md](docs/step3_manifests/summary.md) (latest extract counts, generated by `extract_load`; per-dataset manifests in the same folder).

## Step 4: Data Cleaning (Silver, Iceberg)

See [docs/step4_cleaning.md](docs/step4_cleaning.md) (tables and grain, type choices, key normalization, flatten/explode of the companyfacts JSON and its scope filter, the instance-file ticker, duplicate rules, idempotency, how to run) and [docs/step4_cleaning_counts.md](docs/step4_cleaning_counts.md) (rows in/out, duplicates removed and flagged, normalization fixes, join-key checks, generated by `transform`). The five tables (`fsds_sub`, `fsds_num`, `stooq_prices`, `companyfacts_companies`, `companyfacts_facts`) are `lake.silver.*` Iceberg tables in the Glue Data Catalog (Floci), with data under `s3://ds4300-lake/warehouse/silver/`.

## Step 5: Data Integration (Gold, Iceberg)

See [docs/step5_integration.md](docs/step5_integration.md) (join path, key normalization, selection rules, gold table definitions with "one row = ..." and a column dictionary, how to run) and [docs/step5_join_counts.md](docs/step5_join_counts.md) (rows on each side of every join that fail to match, with hypothesized reasons and example keys, the filing funnel, and gold row counts; generated by the `integrate` service, `spark/jobs/gold.py`, then checked by `spark/jobs/verify_gold.py`). Gold tables in the Glue database `gold`: `filing_returns` (one row = one 10-K/10-Q filing, with market cap at filing and size bucket, Q1) and `company_valuation` (one row = one company as of its latest 10-K, Q2).

## Step 6: Validation

See [docs/step6_validation_overview.md](docs/step6_validation_overview.md). It covers what is checked and why, how to read the results, and the full `docker compose up --build` run. Three files are generated by the `validate` service (`spark/jobs/validate.py`, which exits non-zero on any failure):

- [docs/step6_validation.md](docs/step6_validation.md): row counts source → bronze → silver → gold, with a reconciliation by hop and an explanation for every difference, plus NULL, uniqueness and referential checks on the join keys.
- [docs/step6_traces.md](docs/step6_traces.md): three filings (Apple 10-K, Microsoft 10-Q, Brown-Forman `BF-B` 10-K) traced from Postgres/Mongo through S3 bronze and silver to gold, including the companyfacts cover-page share count and the instance-file ticker (`bfb` → `BF-B`), with the gold metrics recomputed from the source values.
- [docs/step6_trace_walkthrough.md](docs/step6_trace_walkthrough.md) (hand-written): the same three records walked through in prose, with the arithmetic redone by hand.

The traced records are set in `[validation]` in `config/pipeline.toml`.

## Step 7: Serve via Athena

See [docs/step7_athena.md](docs/step7_athena.md) (setup, Floci specifics, and the answers to both business questions) and the generated [docs/step7_query_results.md](docs/step7_query_results.md) (Glue catalog listing and the results of the 7 saved Athena queries in `athena/queries/`). Run by the `serve` compose service (`athena/serve.py`) after `validate`.
