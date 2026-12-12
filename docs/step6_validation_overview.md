# Step 6: Validation

The `validate` service runs `spark/jobs/validate.py` after `integrate`. It checks the pipeline from the source databases to the gold tables and exits non-zero on any failure, which stops `docker compose up`. All numbers are computed on each run and written to:

- [step6_validation.md](step6_validation.md) / [.json](step6_validation.json): row counts at every hop, reconciliation with an explanation for each difference, key checks, trace summary.
- [step6_traces.md](step6_traces.md) / [.json](step6_traces.json): the three traced records with their values at every hop. A hand-written version is in [step6_trace_walkthrough.md](step6_trace_walkthrough.md).

## Row counts: raw, clean, curated

For each dataset the job counts rows at every hop itself and compares them with what the earlier stages recorded.

| Hop | Must hold |
|---|---|
| Step 2 baseline to live source | Equal (the source hasn't changed since bootstrap) |
| Source to bronze | Manifest `source_at_extract` = manifest `total_rows` = live source count |
| Bronze manifest to bronze files | Rows read from exactly the manifest's files = manifest total |
| Bronze to silver (FSDS, Stooq) | Exact duplicates recounted here on the raw bronze strings = Step 4's count, and silver rows + duplicates + collapsed = bronze rows |
| Bronze to silver (companyfacts) | Fact values re-exploded here with separate code; documents, in-scope values and filtered values match Step 4 |
| `silver.fsds_sub` to `gold.filing_returns` | 10-K/10-Q filings minus those with no companyfacts document minus those with no Stooq ticker (ticker derivation re-implemented here) = gold rows, and both subtractions match Step 5 |
| `gold.filing_returns` to `gold.company_valuation` | Distinct CIKs with a 10-K = gold rows |
| `silver.fsds_num`, `silver.stooq_prices`, `companyfacts_facts` to gold | Informational (INFO), since facts become columns and prices are looked up |

The duplicate recount is the important one. Step 4's "rows in = rows out + removed" holds by construction, so recounting duplicates from bronze with different code is what actually shows silver only removed rows that were identical in the source. Any difference the explanations don't account for is marked FAIL and fails the service.

Result of the reference run:

| Dataset | Source | Bronze | Silver | Gold |
|---|---|---|---|---|
| fsds_sub | 26,703 | 26,703 | 26,703 | filing_returns 13,394, company_valuation 3,322 |
| fsds_num | 15,038,040 | 15,038,040 | 15,038,037 (3 exact duplicates removed) | 177,051 facts used |
| stooq_prices | 3,573,628 | 3,573,628 | 3,573,628 | 3,407 tickers used |
| edgar_companyfacts | 6,027 documents | 6,027 | companyfacts_companies 6,027, companyfacts_facts 14,256,069 (of 79,272,079 values; 65,016,010 filed before 2025-01-01) | 3,407 companies in filing_returns, 3,322 in company_valuation, 11,507 filings use the cover-page share count |

## Key checks

| Table | Key | Rule |
|---|---|---|
| `gold.filing_returns` | `adsh` | Unique; `adsh`, `cik`, `ticker`, `form`, `filed` never NULL; `cik` 10 digits |
| `gold.company_valuation` | `cik` | Unique; `cik`, `ticker`, `adsh`, `filed` never NULL; `cik` 10 digits |
| `silver.fsds_sub` | `adsh` | Unique, not NULL; `cik` 10 digits |
| `silver.companyfacts_companies` | `cik` | Unique, not NULL, 10 digits |
| `silver.companyfacts_facts` | `(cik, taxonomy, tag, unit, accn, period_start, period_end)` | Not NULL except `period_start` (instant facts); duplicates = Step 4's flagged count (0) |
| `silver.stooq_prices` | `(ticker, trade_date)` | Unique, not NULL |
| `silver.fsds_num` | `(adsh, tag, version, ddate, qtrs, uom, segments, coreg)` | Not unique by design; duplicates must equal Step 4's flagged rows (WARN) |

Gold keys must be strictly unique. Referential checks confirm every gold `adsh`, `cik` and `ticker` exists in the silver table it was joined from, every gold cover-page share count exists in `silver.companyfacts_facts`, and every `silver.fsds_num.adsh` exists in `silver.fsds_sub`. All checks passed.

## Traced records

`spark/jobs/trace_records.py` follows three filings, fixed by accession number in `[[validation.traces]]`:

| # | Filing | Why |
|---|---|---|
| 1 | Apple FY2025 10-K, `gold.company_valuation` | Large-cap 10-K: P/E and P/S inputs, cover-page shares, split check, pre-market acceptance |
| 2 | Microsoft FY2026 Q3 10-Q, `gold.filing_returns` | Quarterly growth vs a year earlier and the returns; accepted after the close; the accession number starts with the filing agent's CIK |
| 3 | Brown-Forman FY2026 10-K, `gold.company_valuation` | Edge case: `bfb` matches Stooq `BF-B` only after removing `-`; 5-digit CIK; dual-class company with no cover-page count |

For each record, `step6_traces.md` shows the raw source rows in Postgres and Mongo, the S3 object holding each row and whether it is identical to the source (all columns, and the whole companyfacts JSON line), the typed silver rows, and the gold row. It then recomputes every gold metric in plain Python from the source values, using separate code from `gold.py` that shares only the config parameters, and fails on any mismatch. All three traces match exactly (59/59, 27/27 and 59/59 fields).

## Full pipeline run

We simulated a grader's fresh checkout on 2026-12-11: moved `data/seed/` and `data/seed_dist/` aside so the `seed` service had to download from Google Drive, ran `docker compose down -v`, then `docker compose up -d --build` and `docker compose wait serve`. The machine was an Apple silicon MacBook with a 12 GB Docker VM.

| Stage | Time | Exit |
|---|---|---|
| seed (download about 1.76 GB, verify, extract) | 89 s | 0 |
| bootstrap | 261 s | 0 |
| extract_load | 294 s | 0 |
| transform | 336 s | 0 |
| integrate (`gold.py` + `verify_gold.py`) | 64 s | 0 |
| validate | 340 s | 0 |
| serve (7 Athena saved queries) | 11 s | 0 |
| Total, including image builds and start-up | 1,403 s (23 min 23 s) | |

`validate` reported **PASS (0 failures)**. The Spark stages peak at about 4.1 to 4.2 GiB, so Docker needs at least about 8 GB and 10 to 12 GB is recommended.

The generated reports in `docs/` come from a second from-scratch run on 2026-12-12 (`docker compose down -v`, then `docker compose up -d --build`, with the seed already on disk so the download was skipped). Every stage exited 0 and validation passed again with the same counts: seed 0 s, bootstrap 248 s, extract_load 281 s, transform 364 s, integrate 64 s, validate 350 s, serve 12 s, 1,333 s (22 min 13 s) in total.
