# DS 4300 Project 2: ELT Pipeline

## Step 1: Plan

### Datasets

We chose pair #2, the SEC Financial Statement Data Sets and the EDGAR companyfacts API, and added Stooq daily prices as the third dataset.

| # | Dataset | Publisher | Format | Key fields |
|---|---|---|---|---|
| A | [Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) (FSDS) | SEC (DERA) | Quarterly zip of tab-delimited files (`sub`, `num`, `tag`, `pre`) | `sub`: `adsh` (accession number), `cik`, `sic`, `form`, `period`, `fy`, `fp`, `filed`, `instance`; `num`: `tag`, `ddate`, `qtrs`, `uom`, `value` |
| B | [EDGAR companyfacts API](https://www.sec.gov/search-filings/edgar-application-programming-interfaces), `data.sec.gov/api/xbrl/companyfacts/CIK##########.json` | SEC | Nested JSON, one document per company with every XBRL fact it has filed | `cik`, `entityName`, `facts.<taxonomy>.<tag>.units.<unit>[]` with `{start, end, val, accn, fy, fp, form, filed, frame}` |
| C | Stooq U.S. Daily Historical Prices | Stooq.com | Zip of ~13.5k CSV-style `.txt` files, one per ticker | `<TICKER>` (e.g. `AAPL.US`), `<DATE>` (YYYYMMDD), `<OPEN>`, `<HIGH>`, `<LOW>`, `<CLOSE>`, `<VOL>` |

### Third dataset

- Source: Stooq.com free bulk database, https://stooq.com/db/h/ (Daily, U.S., ASCII).
- Name: `d_us_txt.zip`, U.S. daily OHLCV prices for NASDAQ, NYSE and NYSE MKT stocks and ETFs.
- Snapshot: downloaded 2026-12-11; 603 MB zipped, 2.05 GB unzipped, 13,522 files, split-adjusted prices through 2026-12-10. The download sits behind a browser JavaScript check, so it was downloaded once by hand and is stored in the git-ignored `data/seed/` folder.
- Join key: the ticker, joined directly to dataset A. The ticker is derived from FSDS `sub.instance`, the XBRL instance file name, which filers usually start with their ticker (`aapl-20250927_htm.xml` gives `AAPL`, `bfb-20260430_htm.xml` gives `BFB`, which matches Stooq `BF-B`). We match Stooq's normalized tickers exactly first, then after removing Stooq's `-` class separator.

### How the datasets join

FSDS is the hub. companyfacts joins it on CIK (and on accession number for the per-filing cover-page share count), and Stooq joins it on the ticker from `sub.instance`.

```
EDGAR companyfacts (B)                      FSDS (A)                                Stooq (C)
_id "0000320193" / cik 320193   <-- cik --  sub.cik (int, no leading zeros)
...EntityCommonStockSharesOutstanding
   .units.shares[].accn         <-- adsh -- sub.adsh ("0000320193-25-000079")
                                            sub.instance ("aapl-20250927_htm.xml")
                                              -> "AAPL" ------- ticker ----------->  <TICKER> "AAPL.US" -> "AAPL"
                                            sub.accepted / filed --- date ------->  <DATE> (trading day on/after)
```

Normalization planned for Step 4: CIKs left-padded to 10 digits in A and B; Stooq tickers uppercased, trimmed, `.US` removed and class separators unified to `-`; the FSDS instance prefix uppercased with any trailing date removed; dates converted to `DATE`; company names trimmed, case-folded and stripped of diacritics.

### Business questions

**Q1. Do earnings results move the stock, and does it depend on company size?** For 10-Q and 10-K filings, do companies that report year-over-year growth in revenue and net income earn higher stock returns in the 1, 5 and 30 trading days after the filing than companies that report declines, and is that effect different for small vs. large companies?

- A gives the filing date, revenue and net income for the current and prior-year periods (`num` has both in the same filing), the ticker (from `sub.instance`) and the industry (`sub.sic`).
- B gives the filing's cover-page shares outstanding (`dei:EntityCommonStockSharesOutstanding` with `accn` equal to the filing's `adsh`). With the price this gives market cap at filing and the size bucket (small < $2B, mid $2-10B, large >= $10B).
- C gives the closing prices before and after the filing, used for the forward returns and the market cap.

**Q2. Which industries look most expensive relative to earnings and sales?** As of each company's latest 10-K, what are the P/E and P/S ratios, and how do they differ by industry (SIC) and listing exchange?

- A gives annual diluted EPS, revenue, the industry (`sub.sic`, mapped to SIC major group and division) and a fallback share count. P/E = price / diluted EPS.
- B gives the 10-K's cover-page shares outstanding for the market cap. P/S = (price x shares) / revenue.
- C gives the closing price on or after the 10-K filing date and the listing exchange (the Stooq folder: NASDAQ, NYSE, NYSE MKT).

### Initial pipeline plan

Scope, chosen to keep the data manageable and avoid hammering the sources:

- A: 4 quarters, 2025q4 to 2026q3, so every filer's 10-K appears once. About 290 MB zipped, ~25k `sub` rows and ~16M `num` rows. Only `sub` and `num` are loaded.
- B: only CIKs that filed a 10-K or 10-Q in scope (6,028; 6,027 have a companyfacts document). Taken from the SEC's bulk `companyfacts.zip` in one request instead of ~6,000 API calls, so each document is exactly the API response. 849 MB zipped, 11.95 GB of JSON.
- C: stock files only (no ETFs), prices from 2025-01-01.

The architecture is a medallion ELT pipeline in Docker Compose:

| Layer | Where | What |
|---|---|---|
| Seed | `data/seed/` (git-ignored) | One-time snapshots of the raw downloads, so `docker compose up` never contacts the SEC or Stooq |
| Source systems | PostgreSQL (A and C), MongoDB (B) | See [Step 2](docs/step2_source_systems.md) |
| Bronze | S3 on Floci, `s3://ds4300-lake/raw/<dataset>/<YYYY-MM-DD>/` | Unchanged extracts (Postgres to Parquet, Mongo to gzipped JSON Lines) plus a `_manifest.json` |
| Silver | Iceberg tables in the Glue Data Catalog on Floci | Typed, flattened/exploded, normalized and deduplicated with PySpark |
| Gold | Iceberg tables | `filing_returns` (one row per 10-K/10-Q filing) for Q1, `company_valuation` (one row per company at its latest 10-K) for Q2 |
| Serve | Glue + Athena on Floci | At least 3 views or saved queries answering Q1 and Q2 |
| Validate | PySpark/Python | Row counts raw to gold, key checks, 3 traced records |

The tools are Python 3 (`psycopg`, `pymongo`, `pyarrow`, `boto3`), PySpark with the Iceberg runtime and AWS bundle, and Floci (`floci/floci:2.6.0`, the AWS emulator from class) for S3, Glue and Athena. The stages run in order through `depends_on` conditions, so one `docker compose up` runs everything. Non-secret settings are in [`config/pipeline.toml`](config/pipeline.toml); secrets go in `.env` (template [`.env.example`](.env.example)).

Risks we identified up front: Stooq prices are split-adjusted while 10-K EPS and share counts are as filed, so a later split distorts P/E and market cap (handled in Step 5); `num` has many values per tag (segments, co-registrants, periods) and must be filtered to company-level rows; ~16M `num` rows make bootstrap slow, so we load with `COPY`; and we needed to confirm Floci's Athena can query Iceberg tables in its Glue catalog (it can, with saved queries; see Step 7).

### Feasibility check and redesign

The first feasibility check (2026-12-11, `planning/profile_sources.py`, output in [docs/step1_profile.md](docs/step1_profile.md)) was written for a first design in which dataset B was the EDGAR submissions API and Stooq joined FSDS through its `tickers[]`. Its numbers are kept as history: FSDS `2026q3.zip` had 6,516 `sub` and 3,905,397 `num` rows; the needed tags (`NetIncomeLoss`, `EarningsPerShareDiluted`, the two revenue tags, the share-count tags) were all present; and of 5,483 CIKs filing a 10-K/10-Q in 2026q3, 5,007 (91%) had an SEC ticker and 4,332 of those (87%) matched a Stooq stock file.

Pair #2 is FSDS plus the companyfacts API, and the third dataset has to join one of the original two directly, so on 2026-12-11 we replaced the submissions API with companyfacts and changed Stooq to join FSDS on the ticker from `sub.instance`. Measured for the new design:

| Check | Result |
|---|---|
| companyfacts documents | 6,027 of 6,028 in-scope CIKs (CIK 0001953940 has no XBRL facts); largest document 9.3 MB, under Mongo's 16 MB limit |
| Fact values | 79.3M in total (2009-2026, 12,384 taxonomy/tag pairs); 14.3M filed on or after 2025-01-01 |
| Cover-page shares | `dei:EntityCommonStockSharesOutstanding` exists for 19,070 in-scope FSDS accession numbers |
| Ticker from `sub.instance` | 3,443 of 6,028 companies' latest filing prefix matches a Stooq ticker (3,486 in some filing). Where an SEC ticker exists, 98.7% agree with it. The submissions route matched 4,394. |
| Shared prefixes | 71 tickers are claimed by 150 companies; gold keeps the company with the most filings naming the ticker, then the lowest CIK (right in 56 of 68 cases checked) |

## Steps 2 to 7

| Step | Write-up | Generated results |
|---|---|---|
| 2. Source systems | [step2_source_systems.md](docs/step2_source_systems.md) | [step2_baseline_counts.md](docs/step2_baseline_counts.md) |
| 3. Extract and load (bronze) | [step3_bronze_layer.md](docs/step3_bronze_layer.md) | [step3_manifests/summary.md](docs/step3_manifests/summary.md) |
| 4. Cleaning (silver) | [step4_cleaning.md](docs/step4_cleaning.md) | [step4_cleaning_counts.md](docs/step4_cleaning_counts.md) |
| 5. Integration (gold) | [step5_integration.md](docs/step5_integration.md) | [step5_join_counts.md](docs/step5_join_counts.md) |
| 6. Validation | [step6_validation_overview.md](docs/step6_validation_overview.md), [step6_trace_walkthrough.md](docs/step6_trace_walkthrough.md) | [step6_validation.md](docs/step6_validation.md), [step6_traces.md](docs/step6_traces.md) |
| 7. Athena | [step7_athena.md](docs/step7_athena.md) | [step7_query_results.md](docs/step7_query_results.md) |
