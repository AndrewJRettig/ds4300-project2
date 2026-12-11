# Step 6: Validation

The `validate` compose service runs `spark/jobs/validate.py` after `integrate` finishes. It checks the whole
pipeline, from the source databases to the gold tables, and **exits non-zero if anything fails**, so
`docker compose up` reports the failure. Every number is computed on each run and written to generated files.
This document only explains what is checked and how to read the results.

| Generated file | Contents |
|---|---|
| [step6_validation.md](step6_validation.md) / [.json](step6_validation.json) | Row counts source → bronze → silver → gold, reconciliation by hop with explanations, key checks, trace summary |
| [step6_traces.md](step6_traces.md) / [.json](step6_traces.json) | Three records traced hop by hop with their actual values (tables ready for slides) |

Settings: `[validation]` in [`config/pipeline.toml`](../config/pipeline.toml) (output paths and the three traced filings).

## 1. Row counts: raw → clean → curated

For each dataset, the job counts rows at every hop itself and compares them with the counts the earlier stages
recorded (Step 2 baseline, Step 3 manifests, Step 4 cleaning counts, Step 5 join counts):

| Hop | How it is counted | Must hold (otherwise FAIL) |
|---|---|---|
| Step 2 baseline → source now | `docs/step2_baseline_counts.json` vs. a live `count(*)` in Postgres / `count_documents` in Mongo | equal (the source hasn't changed since bootstrap) |
| source → bronze | manifest `source_at_extract` vs. manifest `total_rows` | equal, and equal to the live source count |
| bronze manifest → bronze files | Spark reads exactly the files the manifest lists in the latest `raw/<dataset>/<date>/` prefix (never a `part-*` glob: a failed extract can leave unlisted files there) | equal to the manifest |
| bronze → silver (1:1 tables) | Iceberg `count()` of the silver table; exact duplicates **recounted here** on the raw bronze strings (group by every column except the lineage column silver ignores: `source_quarter` for FSDS, `source_file` for Stooq) | recounted duplicates = Step 4's `exact_duplicates_removed` (else FAIL: silver merged rows that differ in the source); silver rows + recounted duplicates + Step 4's `collapsed_after_typing` = bronze rows; silver was built from the latest bronze prefix |
| bronze → silver (companyfacts) | the bronze JSON lines are re-parsed with validate's own schema and every fact value is **exploded here** (`explode` four levels deep, not silver's per-document `aggregate`): all values, and those in scope (`filed >= [silver.companyfacts].min_filed`); exact duplicates recounted on the raw JSON lines (documents, via a hash of the whole line) and on the raw in-scope values (all fields) | documents = `companyfacts_companies` rows + duplicates; values in documents and filtered values = Step 4's; in-scope values = Step 4 `rows_in` = `companyfacts_facts` rows + duplicates + collapsed |
| silver.fsds_sub → gold.filing_returns | filings with form 10-K/10-Q, minus filings whose CIK has no companyfacts document, minus filings whose company gets no Stooq ticker, with the ticker derivation (instance prefix → exact / without-`-` match → latest matching filing → shared-ticker tie-break) **re-implemented here** independently of `gold.py` | equals the gold row count, and the two subtractions equal the Step 5 join-failure counts |
| gold.filing_returns → gold.company_valuation | distinct CIKs with a 10-K in `filing_returns` | equals the gold row count; the companies with only 10-Qs equal the Step 5 bucket |
| silver.companyfacts_companies → gold | companies with an in-scope filing and a re-derived Stooq ticker | equals the distinct CIKs in `filing_returns`, and every gold (cik, ticker) equals the re-derived pair |
| silver.companyfacts_facts → gold | cover-page share facts for gold filings vs. gold rows with `shares_source = companyfacts_cover` | informational (ℹ️); fails if more gold rows use a cover-page count than have the fact |
| silver.fsds_num, silver.stooq_prices → gold | facts used / tickers used | informational (ℹ️): facts become columns and prices are looked up, so rows are not carried one-to-one |

Why the duplicate recount matters: Step 4's own "rows in = rows out + removed" is bookkeeping (each removal is
measured as before − after), so it holds by construction. Recounting the exact duplicates from the bronze files with
different code, and requiring the same number, is what actually checks that silver removed only rows that were
identical in the source.

Every row of the reconciliation table includes an **explanation** generated from the counts, for example the number of
exact duplicates removed, how many companyfacts values were filtered by date, which forms were filtered out
(amendments, 8-K, 20-F, ...), and how many filings failed each join. A difference that these do not account for is marked ❌, listed
under **Failures**, and fails the service.

## 2. Join keys: not NULL, unique where expected

| Table | Key | Rule |
|---|---|---|
| `gold.filing_returns` | `adsh` | unique; `adsh`, `cik`, `ticker`, `form`, `filed` never NULL; `cik` is 10 digits (`verify_gold.py` also checks `reaction_date` is never NULL and follows `accepted` and the 16:00 rule, and `base_price_date` < `reaction_date`) |
| `gold.company_valuation` | `cik` (and `adsh`) | unique; `cik`, `ticker`, `adsh`, `filed` never NULL; `cik` is 10 digits |
| `silver.fsds_sub` | `adsh` | unique; `adsh`, `cik` not NULL; `cik` 10 digits |
| `silver.companyfacts_companies` | `cik` | unique, not NULL, 10 digits |
| `silver.companyfacts_facts` | `(cik, taxonomy, tag, unit, accn, period_start, period_end)` | key columns not NULL except `period_start` (NULL for instant facts); duplicates must equal Step 4's flagged rows (0 in this data) |
| `silver.stooq_prices` | `(ticker, trade_date)` | unique, not NULL |
| `silver.fsds_num` | `(adsh, tag, version, ddate, qtrs, uom, segments, coreg)` | key columns not NULL (segments/coreg are NULL by design); **not unique by design**: duplicates must equal the rows Step 4 flagged `is_duplicate` (⚠️), and gold drops facts whose duplicates disagree |

Silver flags natural-key duplicates rather than dropping them (Step 4). So for silver, duplicates are ⚠️ when they match
Step 4's flagged count and ❌ when they don't. Gold keys must be strictly unique.

Referential checks confirm every gold key exists in the table it was joined from: `filing_returns.adsh` in
`silver.fsds_sub`; `cik` of both gold tables in `silver.companyfacts_companies`; `ticker` of both gold tables in
`silver.stooq_prices`; every gold `(cik, adsh, cover_shares)` among the cover-page facts of `silver.companyfacts_facts`;
and `company_valuation (cik, adsh)` among the 10-K rows of `filing_returns`. They also confirm that every
`silver.fsds_num.adsh` exists in `silver.fsds_sub` and every `silver.companyfacts_facts.cik` in
`silver.companyfacts_companies`.

## 3. Three traced records

`spark/jobs/trace_records.py` follows three filings listed in `[[validation.traces]]`. They are fixed by accession number,
so every run traces the same records:

| # | Filing | Why it was chosen |
|---|---|---|
| 1 | Apple FY2025 10-K → `gold.company_valuation` | large-cap 10-K; P/E and P/S inputs (diluted EPS, revenue), the cover-page shares from companyfacts (market cap, size bucket), the split check, and the price on/after the reaction date (accepted 06:01, pre-market); instance `aapl-...` → `AAPL` (exact) |
| 2 | Microsoft FY2026 Q3 10-Q → `gold.filing_returns` | quarterly revenue/net income vs. a year earlier, the closes behind `ret_1d/5d/30d`, and the market cap at filing from this 10-Q's cover page (size bucket); accepted 16:06, after the close, so returns start the next day; the adsh prefix is the filing agent's CIK, not Microsoft's |
| 3 | Brown-Forman FY2026 10-K → `gold.company_valuation` | the edge case of the ticker derivation: instance `bfb-...` → `BFB`, which matches Stooq's `BF-B` only after removing `-` (sister line `BF-A`); a short CIK `14693` → `0000014693`; a dual-class company with no company-level cover-page count; an after-close (16:02) Friday filing |

For each record, `step6_traces.md` shows:

1. **Source**: the raw text rows in Postgres `fsds.sub`, `fsds.num` (company-level facts for the configured tags in the
   current and prior-year periods) and `prices.daily` (the base close and the closes on days 1/5/30), and the Mongo
   `edgar.companyfacts` document (sizes) with its `dei:EntityCommonStockSharesOutstanding` values for this accession.
   The `accepted` text is shown, since it sets the reaction date, and the `instance` text, since it gives the ticker.
2. **Bronze**: the S3 object key that holds each row, the raw row, and whether it is identical to the source. All
   columns are compared, and the whole companyfacts document (the full JSON line) is compared, not just the displayed fields.
3. **Silver**: the typed and normalized rows (CIK zero-padded, `'20251031'` → DATE, `'BF-B.US'` → `'BF-B'`,
   `instance_ticker` `'BFB'`, values → decimal, names normalized), including the `companyfacts_facts` rows of the
   cover-page fact.
4. **Gold**: the full gold row(s).
5. **What changed along the way**: one table with each key field at each hop.
6. **Recomputed by hand**: the gold metrics (reaction date, revenue, net income, YoY growth, base close and returns
   including the window-gap rule, price, EPS, share-scale fixes, split check and factor, cover-page shares and their
   source, market cap and size bucket, P/E and its flag, P/S, SIC major group, exchange)
   recomputed in plain Python from the **source** values, using the rules in
   [step5_integration.md](step5_integration.md), and compared with the gold row. The split check reads the
   company's later in-scope filings from Postgres. Only the configured parameters (tags, units, thresholds) are
   shared with `gold.py`; the logic is separate code. The **ticker** is also derived independently: every in-scope
   `fsds.sub` row's `instance` in Postgres is matched against the Stooq tickers with prices in Postgres (exact, then
   without `-`), for every company with a Mongo document, including the shared-ticker tie-break; it must equal gold's,
   and the price lookups use it. The cover-page shares come straight from the Mongo document. Any mismatch fails the
   service.

If a traced filing is missing from silver/gold (e.g. after a scope change), the trace fails with a message naming the
missing hop. To trace a different record, change the adsh in `[[validation.traces]]`.

## 4. Full pipeline run

A single command runs everything from an empty state, including creating and loading the source systems:

```bash
docker compose up --build
```

| Order | Service | What it does | Waits for |
|---|---|---|---|
| 0 | `seed` | makes sure `data/seed/` is complete: no-op if it is, otherwise downloads the archives listed in `config/seed_mirror.toml`, verifies their SHA-256 checksums and extracts them (never contacts the SEC or Stooq) | – |
| 1 | `postgres`, `mongo`, `floci` | source databases and the local AWS emulator (S3, Glue, Athena) | – (healthchecks) |
| 2 | `bootstrap` | loads `data/seed/` (FSDS zips, Stooq zip, `companyfacts.zip`) into Postgres/Mongo; writes `docs/step2_baseline_counts.*` | seed completed successfully, postgres + mongo healthy |
| 3 | `extract_load` | copies every source table/collection to `s3://ds4300-lake/raw/<dataset>/<date>/` + manifests; writes `docs/step3_manifests/` | bootstrap completed successfully, floci healthy |
| 4 | `transform` | bronze → silver Iceberg tables (Glue database `silver`); writes `docs/step4_cleaning_counts.*` | extract_load completed successfully |
| 5 | `integrate` | silver → gold Iceberg tables (Glue database `gold`) + `verify_gold.py`; writes `docs/step5_join_counts.*` | transform completed successfully |
| 6 | `validate` | this step; writes `docs/step6_validation.*` and `docs/step6_traces.*` | integrate completed successfully |
| 7 | `serve` | Step 7: saves and runs the Athena queries; writes `docs/step7_query_results.md` | validate completed successfully |

Each stage depends on the previous one with `condition: service_completed_successfully`, so a failure stops
everything downstream. `data/seed/` is git-ignored; the `seed` service fills it from the mirror on a fresh checkout,
so nothing has to be prepared by hand (see the README). To start from a truly empty state, remove the named volumes
(`pgdata`, `mongodata`, `flocidata`) first.
Every stage is idempotent, so running `docker compose up` again replaces each layer instead of appending to it.

### Final run results (2026-12-11)

A grader's fresh checkout, simulated: `data/seed/` and `data/seed_dist/` were moved aside (so the `seed` service had to download all three archives from Google Drive and verify their checksums), then `docker compose down -v` (empty Postgres, Mongo and Floci volumes), `docker compose up -d --build`, and `docker compose wait serve`. Machine: MacBook (Apple silicon), Docker Desktop with a 12 GB VM, Mongo's cache capped at 1 GB.

| Stage | Time | Exit |
|---|---|---|
| seed (download 3 archives, about 1.76 GB, from Google Drive; verify; extract) | 89 s | 0 |
| bootstrap (FSDS + Stooq → Postgres, companyfacts → Mongo) | 261 s | 0 |
| extract_load (all 4 datasets → S3 bronze) | 294 s | 0 |
| transform (bronze → silver) | 336 s | 0 |
| integrate (`gold.py` + `verify_gold.py`) | 64 s | 0 |
| validate | 340 s | 0 |
| serve (7 Athena saved queries) | 11 s | 0 |
| **Total**, including image builds and container start-up | **1,403 s (23 min 23 s)** | |

`validate` reports **PASS (0 failures)**, and all 3 traces recompute exactly (59/59, 27/27, 59/59 fields).

| Dataset | Source | Bronze | Silver | Gold |
|---|---|---|---|---|
| fsds_sub | 26,703 | 26,703 | 26,703 | filing_returns 13,394 · company_valuation 3,322 |
| fsds_num | 15,038,040 | 15,038,040 | 15,038,037 (3 exact duplicates removed) | 177,051 facts used |
| stooq_prices | 3,573,628 | 3,573,628 | 3,573,628 | 3,407 tickers used |
| edgar_companyfacts | 6,027 documents | 6,027 | companyfacts_companies 6,027 · companyfacts_facts 14,256,069 (of 79,272,079 values; 65,016,010 filed before 2025-01-01) | 3,407 companies in filing_returns · 3,322 in company_valuation · 11,507 filings use the cover-page share count |

Memory: the Spark stages peak at about 4.1–4.2 GiB (transform, validate), so Docker needs at least about 8 GB, and 10–12 GB is recommended.
