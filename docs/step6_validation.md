# Step 6 Validation Results

Generated 2026-12-12T15:25:26+00:00 by `spark/jobs/validate.py` (the `validate` compose service) in 347.7 s. **Result: PASS** (0 failure(s)). How to read this: [step6_validation_overview.md](step6_validation_overview.md). Full detail: [step6_validation.json](step6_validation.json).

Inputs: step2 generated at 2026-12-12T15:07:35+00:00, step4 generated at 2026-12-12T15:18:32+00:00, step5 generated at 2026-12-12T15:19:28+00:00

## Row counts: raw -> clean -> curated

| Dataset | Source system | Bronze (raw) | Silver (clean) | Gold (curated) |
|---|---|---|---|---|
| `fsds_sub` | 26,703 | 26,703 | `fsds_sub` 26,703 | filing_returns 13,394<br>company_valuation 3,322 |
| `fsds_num` | 15,038,040 | 15,038,040 | `fsds_num` 15,038,037 | facts used (pivoted to columns) 177,051 |
| `stooq_prices` | 3,573,628 | 3,573,628 | `stooq_prices` 3,573,628 | tickers used (price lookups) 3,407 |
| `edgar_companyfacts` | 6,027 | 6,027 | `companyfacts_companies` 6,027<br>`companyfacts_facts` 14,256,069 | companies in filing_returns 3,407<br>companies in company_valuation 3,322<br>filings using cover-page shares 11,507 |

## Reconciliation by hop

Status: PASS = counts reconcile with the documented removals; FAIL = unexplained difference (fails the job); INFO = rows are aggregated or looked up rather than carried one-to-one.

| Dataset | Hop | From | Rows | To | Rows | Difference | Explanation | Status |
|---|---|---|---|---|---|---|---|---|
| `fsds_sub` | Step 2 baseline -> source now | postgres `fsds.sub` (baseline) | 26,703 | postgres `fsds.sub` (live count) | 26,703 | +0 | unchanged since bootstrap | PASS |
| `fsds_sub` | source -> bronze (extract) | postgres `fsds.sub` at extract | 26,703 | manifest `s3://ds4300-lake/raw/fsds_sub/2026-12-12/` | 26,703 | +0 | copied unchanged (parquet, 1 file(s), load date 2026-12-12) | PASS |
| `fsds_sub` | bronze manifest -> bronze files read back | manifest total_rows | 26,703 | rows read from the 1 file(s) the manifest lists under s3://ds4300-lake/raw/fsds_sub/2026-12-12/ | 26,703 | +0 | every file listed in the manifest is present and complete | PASS |
| `fsds_sub` | bronze -> silver.fsds_sub | bronze rows | 26,703 | `silver.fsds_sub` | 26,703 | +0 | 0 exact duplicate raw rows (recounted here on the bronze strings = step4's 0); 0 rows collapsed after typing; 0 rows sharing a natural key `adsh` kept and flagged `is_duplicate` | PASS |
| `fsds_num` | Step 2 baseline -> source now | postgres `fsds.num` (baseline) | 15,038,040 | postgres `fsds.num` (live count) | 15,038,040 | +0 | unchanged since bootstrap | PASS |
| `fsds_num` | source -> bronze (extract) | postgres `fsds.num` at extract | 15,038,040 | manifest `s3://ds4300-lake/raw/fsds_num/2026-12-12/` | 15,038,040 | +0 | copied unchanged (parquet, 16 file(s), load date 2026-12-12) | PASS |
| `fsds_num` | bronze manifest -> bronze files read back | manifest total_rows | 15,038,040 | rows read from the 16 file(s) the manifest lists under s3://ds4300-lake/raw/fsds_num/2026-12-12/ | 15,038,040 | +0 | every file listed in the manifest is present and complete | PASS |
| `fsds_num` | bronze -> silver.fsds_num | bronze rows | 15,038,040 | `silver.fsds_num` | 15,038,037 | -3 | 3 exact duplicate raw rows (recounted here on the bronze strings = step4's 3); 0 rows collapsed after typing; 252 rows sharing a natural key `adsh, tag, version, ddate, qtrs, uom, segments, coreg` kept and flagged `is_duplicate` | PASS |
| `stooq_prices` | Step 2 baseline -> source now | postgres `prices.daily` (baseline) | 3,573,628 | postgres `prices.daily` (live count) | 3,573,628 | +0 | unchanged since bootstrap | PASS |
| `stooq_prices` | source -> bronze (extract) | postgres `prices.daily` at extract | 3,573,628 | manifest `s3://ds4300-lake/raw/stooq_prices/2026-12-12/` | 3,573,628 | +0 | copied unchanged (parquet, 4 file(s), load date 2026-12-12) | PASS |
| `stooq_prices` | bronze manifest -> bronze files read back | manifest total_rows | 3,573,628 | rows read from the 4 file(s) the manifest lists under s3://ds4300-lake/raw/stooq_prices/2026-12-12/ | 3,573,628 | +0 | every file listed in the manifest is present and complete | PASS |
| `stooq_prices` | bronze -> silver.stooq_prices | bronze rows | 3,573,628 | `silver.stooq_prices` | 3,573,628 | +0 | 0 exact duplicate raw rows (recounted here on the bronze strings = step4's 0); 0 rows collapsed after typing; 0 rows sharing a natural key `ticker, trade_date` kept and flagged `is_duplicate` | PASS |
| `edgar_companyfacts` | Step 2 baseline -> source now | mongo `edgar.companyfacts` (baseline) | 6,027 | mongo `edgar.companyfacts` (live count) | 6,027 | +0 | unchanged since bootstrap | PASS |
| `edgar_companyfacts` | source -> bronze (extract) | mongo `edgar.companyfacts` at extract | 6,027 | manifest `s3://ds4300-lake/raw/edgar_companyfacts/2026-12-12/` | 6,027 | +0 | copied unchanged (jsonl, 81 file(s), load date 2026-12-12) | PASS |
| `edgar_companyfacts` | bronze manifest -> bronze files read back | manifest total_rows | 6,027 | documents read from the 81 file(s) the manifest lists under s3://ds4300-lake/raw/edgar_companyfacts/2026-12-12/ | 6,027 | +0 | every file listed in the manifest is present and complete | PASS |
| `edgar_companyfacts` | bronze -> silver.companyfacts_companies | bronze documents | 6,027 | `silver.companyfacts_companies` | 6,027 | +0 | one row per document (CIK) with its taxonomy/tag/fact-value counts; 0 exact duplicate raw rows (recounted here on the bronze strings = step4's 0); 0 rows collapsed after typing; 0 key-duplicate rows flagged | PASS |
| `edgar_companyfacts` | bronze -> silver.companyfacts_facts | 6,027 documents -> 79,272,079 fact values, −65,016,010 filed before 2025-01-01 = values in scope | 14,256,069 | `silver.companyfacts_facts` | 14,256,069 | +0 | `facts.<taxonomy>.<tag>.units.<unit>[]` exploded: one row per fact value; 79,272,079 values = 65,016,010 filtered ([silver.companyfacts].min_filed) + 14,256,069 exploded; 0 exact duplicate raw rows (recounted here on the bronze strings = step4's 0); 0 rows collapsed after typing; 0 key-duplicate rows flagged | PASS |
| `fsds_sub` | silver.fsds_sub -> filings in scope | `silver.fsds_sub` | 26,703 | distinct adsh with form in ['10-K', '10-Q'] | 22,363 | -4,340 | 4,340 filings are other forms (amendments and non-10-K/10-Q forms; top: 20-F 1,073, 11-K 778, 6-K 726, S-1 291, S-1/A 247, 10-Q/A 187) | PASS |
| `fsds_sub` | filings in scope -> gold.filing_returns | in-scope filings | 22,363 | `gold.filing_returns` | 13,394 | -8,969 | −1 filings whose CIK has no companyfacts document (no XBRL facts at the SEC), −8,968 filings whose company's instance prefixes match no Stooq ticker (or lost a shared ticker); expected 13,394. Ticker derivation re-done here; step5 join counts agree | PASS |
| `fsds_sub` | gold.filing_returns -> gold.company_valuation | `gold.filing_returns` (3,407 distinct cik) | 13,394 | `gold.company_valuation` | 3,322 | -10,072 | one row per company (latest 10-K) instead of per filing: 3,407 companies, −85 with only 10-Qs in scope (step5: 85); expected 3,322 | PASS |
| `edgar_companyfacts` | silver.companyfacts_companies -> gold (distinct cik) | `silver.companyfacts_companies` | 6,027 | distinct cik in `gold.filing_returns` | 3,407 | -2,620 | −0 with no in-scope 10-K/10-Q, −2,620 whose instance prefixes match no Stooq ticker (or lost a shared ticker); expected 3,407; gold (cik, ticker) pairs that differ from the re-derived ticker: 0 | PASS |
| `edgar_companyfacts` | silver.companyfacts_facts -> gold (cover-page shares) | `silver.companyfacts_facts` | 14,256,069 | `gold.filing_returns` rows with shares_source = companyfacts_cover | 11,507 | -14,244,562 | looked up, not carried: 38,459 dei:EntityCommonStockSharesOutstanding rows in silver; 11,507 gold filings have one for their (cik, accn), 11,507 use it (the rest had conflicting values at the latest date) | INFO |
| `fsds_num` | silver.fsds_num -> gold (facts as columns) | `silver.fsds_num` | 15,038,037 | company-level facts with a configured tag for gold filings | 177,051 | -14,860,986 | aggregated, not carried row-for-row: the matching current-period/prior-year facts become revenue_*, net_income_*, eps_diluted and diluted_shares columns of the gold rows | INFO |
| `stooq_prices` | silver.stooq_prices -> gold (price lookups) | `silver.stooq_prices` | 3,573,628 | distinct tickers in `gold.filing_returns` | 3,407 | -3,570,221 | looked up, not carried: 9,506 tickers in silver; each gold row reads the last close before the filing's reaction date and the closes on trading days [1, 5, 30] from it | INFO |

## Key checks

NULL counts and uniqueness of join keys; referential checks confirm every gold key exists in the table it was joined from. WARN = duplicates that silver flags by design (not removed).

| Table / check | Rows | NULL counts | Unique key | Duplicate keys (rows) | Status | Note |
|---|---|---|---|---|---|---|
| `gold.filing_returns` | 13,394 | adsh 0, cik 0, ticker 0, form 0, filed 0; `cik` not 10 digits: 0 | `adsh` | 0 (0) | PASS |  |
| `gold.company_valuation` | 3,322 | cik 0, ticker 0, adsh 0, filed 0; `cik` not 10 digits: 0 | `cik` | 0 (0) | PASS |  |
| `gold.company_valuation (adsh)` | 3,322 | – | `adsh` | 0 (0) | PASS |  |
| `silver.fsds_sub` | 26,703 | adsh 0, cik 0; `cik` not 10 digits: 0 | `adsh` | 0 (0) | PASS |  |
| `silver.fsds_num` | 15,038,037 | adsh 0, tag 0, version 0, ddate 0, qtrs 0, uom 0 | `adsh, tag, version, ddate, qtrs, uom, segments, coreg` | 126 (252) | WARN | not unique by design: 252 rows share a key and are flagged `is_duplicate` in silver (= step4 count); gold resolves them |
| `silver.companyfacts_companies` | 6,027 | cik 0; `cik` not 10 digits: 0 | `cik` | 0 (0) | PASS |  |
| `silver.companyfacts_facts` | 14,256,069 | cik 0, taxonomy 0, tag 0, unit 0, accn 0, period_end 0; `cik` not 10 digits: 0 | `cik, taxonomy, tag, unit, accn, period_start, period_end` | 0 (0) | PASS |  |
| `silver.stooq_prices` | 3,573,628 | ticker 0, trade_date 0 | `ticker, trade_date` | 0 (0) | PASS |  |
| gold.filing_returns.adsh in silver.fsds_sub.adsh | – | – | `adsh` | 0 missing | PASS |  |
| gold.filing_returns.cik in silver.companyfacts_companies.cik | – | – | `cik` | 0 missing | PASS |  |
| gold.company_valuation.cik in silver.companyfacts_companies.cik | – | – | `cik` | 0 missing | PASS |  |
| gold.filing_returns.ticker in silver.stooq_prices.ticker | – | – | `ticker` | 0 missing | PASS |  |
| gold.company_valuation.ticker in silver.stooq_prices.ticker | – | – | `ticker` | 0 missing | PASS |  |
| gold.filing_returns (cik, adsh, cover_shares) in silver.companyfacts_facts cover-page facts | – | – | `cik, adsh, cover_shares` | 0 missing | PASS |  |
| gold.company_valuation (cik, adsh) in gold.filing_returns 10-Ks | – | – | `cik, adsh` | 0 missing | PASS |  |
| silver.fsds_num.adsh in silver.fsds_sub.adsh | – | – | `adsh` | 0 missing | PASS |  |
| silver.companyfacts_facts.cik in silver.companyfacts_companies.cik | – | – | `cik` | 0 missing | PASS |  |

## Record traces

Full hop-by-hop tables: [step6_traces.md](step6_traces.md).

| Record | adsh | cik | ticker | Gold table | Status |
|---|---|---|---|---|---|
| Apple FY2025 10-K -> gold.company_valuation | `0000320193-25-000079` | `0000320193` | `AAPL` | `gold.company_valuation` | PASS 59/59 recomputed fields match |
| Microsoft FY2026 Q3 10-Q -> gold.filing_returns | `0001193125-26-191507` | `0000789019` | `MSFT` | `gold.filing_returns` | PASS 27/27 recomputed fields match |
| Brown-Forman FY2026 10-K (ticker BF-B) -> gold.company_valuation | `0000014693-26-000024` | `0000014693` | `BF-B` | `gold.company_valuation` | PASS 59/59 recomputed fields match |
