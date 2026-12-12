# Step 6 Record Traces

Generated 2026-12-12T15:25:26+00:00 by `spark/jobs/trace_records.py` (run by the `validate` service) in 31 s. Records are chosen in `[[validation.traces]]` in `config/pipeline.toml`; every value below is read live from that hop. Strings are shown in quotes, NULL as NULL. Full detail: [step6_traces.json](step6_traces.json).

| # | Record | adsh | cik | ticker | Gold table | Source -> gold recomputation |
|---|---|---|---|---|---|---|
| 1 | Apple FY2025 10-K -> gold.company_valuation | `0000320193-25-000079` | `0000320193` | `AAPL` | `gold.company_valuation` | PASS 59/59 fields match |
| 2 | Microsoft FY2026 Q3 10-Q -> gold.filing_returns | `0001193125-26-191507` | `0000789019` | `MSFT` | `gold.filing_returns` | PASS 27/27 fields match |
| 3 | Brown-Forman FY2026 10-K (ticker BF-B) -> gold.company_valuation | `0000014693-26-000024` | `0000014693` | `BF-B` | `gold.company_valuation` | PASS 59/59 fields match |

---

## Trace 1: Apple FY2025 10-K -> gold.company_valuation

Large-cap 10-K: P/E and P/S inputs (diluted EPS, revenue) from fsds_num, cover-page shares outstanding from companyfacts (dei:EntityCommonStockSharesOutstanding for this accn) for the market cap and size bucket, and the first close on/after the reaction date (accepted 06:01 ET, pre-market, so the same day).

adsh `0000320193-25-000079`, cik `0000320193`, ticker `AAPL`, form 10-K, target `gold.company_valuation`

### Hop 1: source systems (raw text as loaded by bootstrap)

**PostgreSQL `fsds.sub`** (selected columns)

| field | value |
|---|---|
| `adsh` | '0000320193-25-000079' |
| `cik` | '320193' |
| `name` | 'APPLE INC' |
| `sic` | '3571' |
| `form` | '10-K' |
| `period` | '20250930' |
| `fy` | '2025' |
| `fp` | 'FY' |
| `filed` | '20251031' |
| `accepted` | '2025-10-31 06:01:00.0' |
| `instance` | 'aapl-20250927_htm.xml' |
| `source_quarter` | '2025q4' |

**PostgreSQL `fsds.num`**: company-level facts for the configured tags, current period and prior year

| role | tag | version | ddate | qtrs | uom | segments | coreg | value | source_quarter |
|---|---|---|---|---|---|---|---|---|---|
| current | 'CommonStockSharesOutstanding' | 'us-gaap/2025' | '20250930' | '0' | 'shares' | NULL | NULL | '14773260000.0000' | '2025q4' |
| current | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20250930' | '4' | 'USD' | NULL | NULL | '7.4600' | '2025q4' |
| prior year | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20240930' | '4' | 'USD' | NULL | NULL | '6.0800' | '2025q4' |
| current | 'NetIncomeLoss' | 'us-gaap/2025' | '20250930' | '4' | 'USD' | NULL | NULL | '112010000000.0000' | '2025q4' |
| prior year | 'NetIncomeLoss' | 'us-gaap/2025' | '20240930' | '4' | 'USD' | NULL | NULL | '93736000000.0000' | '2025q4' |
| current | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20250930' | '4' | 'USD' | NULL | NULL | '416161000000.0000' | '2025q4' |
| prior year | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20240930' | '4' | 'USD' | NULL | NULL | '391035000000.0000' | '2025q4' |
| current | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20250930' | '4' | 'shares' | NULL | NULL | '15004697000.0000' | '2025q4' |
| prior year | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20240930' | '4' | 'shares' | NULL | NULL | '15408095000.0000' | '2025q4' |

**MongoDB `edgar.companyfacts`** document `_id = 0000320193` (top-level fields and sizes)

| field | value |
|---|---|
| `_id` | '0000320193' |
| `cik` | 320,193 |
| `entityName` | 'Apple Inc.' |
| `taxonomies` | ['dei', 'ffd', 'us-gaap'] |
| `tags` | 520 |
| `facts.dei.EntityCommonStockSharesOutstanding.units.shares values (all filings)` | 71 |

Cover-page shares in that document: `facts.dei.EntityCommonStockSharesOutstanding.units.shares[]` elements with `accn = '0000320193-25-000079'` (gold uses the latest `end`)

| end | val | accn | fy | fp | form | filed | frame |
|---|---|---|---|---|---|---|---|
| '2025-10-17' | 14,776,353,000 | '0000320193-25-000079' | 2025 | 'FY' | '10-K' | '2025-10-31' | 'CY2025Q3I' |

**Ticker from the instance file name**: `aapl-20250927_htm.xml` -> prefix `AAPL` -> Stooq `AAPL` (exact match; raw Stooq ticker AAPL.US). The company's ticker comes from its latest in-scope filing whose prefix matches Stooq: `0000320193-26-000020`.

**PostgreSQL `prices.daily`**: the closes the gold job uses (base = last close before the reaction date, day k = k-th trading day on/after it; reaction date = acceptance date, or the next day if accepted at/after 16:00 ET)

| pick | ticker | date | close | source_file |
|---|---|---|---|---|
| base | 'AAPL.US' | '20251030' | '270.197' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 1 | 'AAPL.US' | '20251031' | '269.17' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 5 | 'AAPL.US' | '20251106' | '268.573' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 30 | 'AAPL.US' | '20251212' | '277.314' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |

### Hop 2: bronze (raw files in S3)

- `fsds_sub`: `s3://ds4300-lake/raw/fsds_sub/2026-12-12/part-20261212T150748Z-acbbc6-00000.parquet`, identical to source in all columns: yes
- `fsds_num`: 63 rows for this adsh/tags, identical to source: yes
- `edgar_companyfacts`: `s3://ds4300-lake/raw/edgar_companyfacts/2026-12-12/part-20261212T150832Z-5ec347-00006.jsonl.gz` (one JSON line of 3,859,379 characters), document identical to Mongo: yes; cover-page shares for this accn in the line: 14,776,353,000.00
- `stooq_prices`: 487 rows for `AAPL.US`, identical to source: yes

Bronze `fsds_sub` row (every column is still a string):

| field | value |
|---|---|
| `adsh` | '0000320193-25-000079' |
| `cik` | '320193' |
| `name` | 'APPLE INC' |
| `sic` | '3571' |
| `form` | '10-K' |
| `period` | '20250930' |
| `fy` | '2025' |
| `fp` | 'FY' |
| `filed` | '20251031' |
| `accepted` | '2025-10-31 06:01:00.0' |
| `instance` | 'aapl-20250927_htm.xml' |
| `source_quarter` | '2025q4' |

Bronze `fsds_num` rows:

| object | tag | version | ddate | qtrs | uom | segments | coreg | value | source_quarter |
|---|---|---|---|---|---|---|---|---|---|
| part-20261212T150748Z-b0fb79-00000.parquet | 'CommonStockSharesOutstanding' | 'us-gaap/2025' | '20250930' | '0' | 'shares' | NULL | NULL | '14773260000.0000' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20240930' | '4' | 'USD' | NULL | NULL | '6.0800' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20250930' | '4' | 'USD' | NULL | NULL | '7.4600' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'NetIncomeLoss' | 'us-gaap/2025' | '20240930' | '4' | 'USD' | NULL | NULL | '93736000000.0000' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'NetIncomeLoss' | 'us-gaap/2025' | '20250930' | '4' | 'USD' | NULL | NULL | '112010000000.0000' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20240930' | '4' | 'USD' | NULL | NULL | '391035000000.0000' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20250930' | '4' | 'USD' | NULL | NULL | '416161000000.0000' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20240930' | '4' | 'shares' | NULL | NULL | '15408095000.0000' | '2025q4' |
| part-20261212T150748Z-b0fb79-00000.parquet | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20250930' | '4' | 'shares' | NULL | NULL | '15004697000.0000' | '2025q4' |

Bronze `stooq_prices` rows:

| pick | object | ticker | date | close | source_file |
|---|---|---|---|---|---|
| base | part-20261212T150824Z-fc44d3-00000.parquet | 'AAPL.US' | '20251030' | '270.197' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 1 | part-20261212T150824Z-fc44d3-00000.parquet | 'AAPL.US' | '20251031' | '269.17' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 5 | part-20261212T150824Z-fc44d3-00000.parquet | 'AAPL.US' | '20251106' | '268.573' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 30 | part-20261212T150824Z-fc44d3-00000.parquet | 'AAPL.US' | '20251212' | '277.314' | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |

### Hop 3: silver (typed and normalized Iceberg tables)

**`silver.fsds_sub`**

| field | value |
|---|---|
| `adsh` | '0000320193-25-000079' |
| `cik` | '0000320193' |
| `cik_int` | 320,193 |
| `name` | 'APPLE INC' |
| `name_normalized` | 'APPLE INC' |
| `sic` | 3571 |
| `form` | '10-K' |
| `period` | 2025-09-30 |
| `fy` | 2025 |
| `fp` | 'FY' |
| `filed` | 2025-10-31 |
| `accepted` | 2025-10-31T06:01:00 |
| `instance` | 'aapl-20250927_htm.xml' |
| `instance_ticker_raw` | 'aapl' |
| `instance_ticker` | 'AAPL' |
| `source_quarter` | '2025q4' |
| `is_duplicate` | false |

**`silver.fsds_num`** (segments/coreg NULL = company level; `ddate` DATE, `value` decimal)

| adsh | tag | version | ddate | qtrs | uom | segments | coreg | value | is_duplicate |
|---|---|---|---|---|---|---|---|---|---|
| '0000320193-25-000079' | 'CommonStockSharesOutstanding' | 'us-gaap/2025' | 2025-09-30 | 0 | 'shares' | NULL | NULL | 14,773,260,000.0000 | false |
| '0000320193-25-000079' | 'EarningsPerShareDiluted' | 'us-gaap/2025' | 2024-09-30 | 4 | 'USD' | NULL | NULL | 6.0800 | false |
| '0000320193-25-000079' | 'EarningsPerShareDiluted' | 'us-gaap/2025' | 2025-09-30 | 4 | 'USD' | NULL | NULL | 7.4600 | false |
| '0000320193-25-000079' | 'NetIncomeLoss' | 'us-gaap/2025' | 2024-09-30 | 4 | 'USD' | NULL | NULL | 93,736,000,000.0000 | false |
| '0000320193-25-000079' | 'NetIncomeLoss' | 'us-gaap/2025' | 2025-09-30 | 4 | 'USD' | NULL | NULL | 112,010,000,000.0000 | false |
| '0000320193-25-000079' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | 2024-09-30 | 4 | 'USD' | NULL | NULL | 391,035,000,000.0000 | false |
| '0000320193-25-000079' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | 2025-09-30 | 4 | 'USD' | NULL | NULL | 416,161,000,000.0000 | false |
| '0000320193-25-000079' | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | 2024-09-30 | 4 | 'shares' | NULL | NULL | 15,408,095,000.0000 | false |
| '0000320193-25-000079' | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | 2025-09-30 | 4 | 'shares' | NULL | NULL | 15,004,697,000.0000 | false |

**`silver.companyfacts_companies`**

| field | value |
|---|---|
| `cik` | '0000320193' |
| `cik_int` | 320,193 |
| `entity_name` | 'Apple Inc.' |
| `entity_name_normalized` | 'APPLE INC.' |
| `taxonomy_count` | 3 |
| `tag_count` | 520 |
| `fact_count` | 25,604 |
| `facts_in_scope` | 2345 |
| `is_duplicate` | false |

**`silver.companyfacts_facts`** rows for `dei:EntityCommonStockSharesOutstanding` with `accn = adsh` (exploded from facts -> taxonomy -> tag -> units -> values[]; dates typed, `val` decimal)

| cik | taxonomy | tag | unit | period_start | period_end | val | accn | fy | fp | form | filed | frame | is_duplicate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| '0000320193' | 'dei' | 'EntityCommonStockSharesOutstanding' | 'shares' | NULL | 2025-10-17 | 14,776,353,000.000000 | '0000320193-25-000079' | 2025 | 'FY' | '10-K' | 2025-10-31 | 'CY2025Q3I' | false |

Split factor for share counts: the company's latest in-scope 10-K `0000320193-25-000079` has split_factor 1; applied to this filing's share count: 1.

**`silver.stooq_prices`**

| pick | ticker | ticker_raw | trade_date | close | source_file |
|---|---|---|---|---|---|
| base | 'AAPL' | 'AAPL.US' | 2025-10-30 | 270.197 | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 1 | 'AAPL' | 'AAPL.US' | 2025-10-31 | 269.17 | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 5 | 'AAPL' | 'AAPL.US' | 2025-11-06 | 268.573 | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |
| day 30 | 'AAPL' | 'AAPL.US' | 2025-12-12 | 277.314 | 'data/daily/us/nasdaq stocks/1/aapl.us.txt' |

### Hop 4: gold

**`gold.filing_returns`**

| field | value |
|---|---|
| `adsh` | '0000320193-25-000079' |
| `cik` | '0000320193' |
| `company_name` | 'Apple Inc.' |
| `ticker` | 'AAPL' |
| `exchange` | 'Nasdaq' |
| `ticker_match` | 'exact' |
| `instance_ticker` | 'AAPL' |
| `sic` | 3571 |
| `sic_major_group` | '35 Industrial & Commercial Machinery & Computer Equipment' |
| `sic_division` | 'Manufacturing' |
| `form` | '10-K' |
| `fy` | 2025 |
| `fp` | 'FY' |
| `period` | 2025-09-30 |
| `filed` | 2025-10-31 |
| `accepted` | 2025-10-31T06:01:00 |
| `accepted_after_close` | false |
| `reaction_date` | 2025-10-31 |
| `revenue_tag` | 'RevenueFromContractWithCustomerExcludingAssessedTax' |
| `revenue_current` | 416,161,000,000.00 |
| `revenue_prior_year` | 391,035,000,000.00 |
| `revenue_yoy_growth` | 0.0642551 |
| `net_income_current` | 112,010,000,000.00 |
| `net_income_prior_year` | 93,736,000,000.00 |
| `net_income_yoy_change` | 18,274,000,000.00 |
| `net_income_yoy_growth` | 0.194952 |
| `growth_bucket` | 'both_up' |
| `base_price_date` | 2025-10-30 |
| `base_close` | 270.197 |
| `ret_1d` | -0.00380093 |
| `ret_5d` | -0.00601043 |
| `ret_30d` | 0.02634 |
| `cover_shares` | 14,776,353,000.00 |
| `cover_shares_scale_applied` | 1 |
| `shares_source` | 'companyfacts_cover' |
| `shares_split_factor` | 1 |
| `shares_outstanding` | 14,776,353,000.00 |
| `market_cap_at_filing` | 3,992,526,251,541.00 |
| `size_bucket` | 'large' |

**`gold.company_valuation`**

| field | value |
|---|---|
| `cik` | '0000320193' |
| `name` | 'Apple Inc.' |
| `ticker` | 'AAPL' |
| `exchange` | 'Nasdaq' |
| `ticker_match` | 'exact' |
| `sic` | 3571 |
| `sic_major_group` | '35 Industrial & Commercial Machinery & Computer Equipment' |
| `sic_division` | 'Manufacturing' |
| `adsh` | '0000320193-25-000079' |
| `fy` | 2025 |
| `period` | 2025-09-30 |
| `filed` | 2025-10-31 |
| `accepted` | 2025-10-31T06:01:00 |
| `accepted_after_close` | false |
| `reaction_date` | 2025-10-31 |
| `price_date` | 2025-10-31 |
| `price` | 269.17 |
| `eps_diluted` | 7.46 |
| `eps_diluted_as_filed` | 7.46 |
| `revenue_annual` | 416,161,000,000.00 |
| `net_income_annual` | 112,010,000,000.00 |
| `diluted_shares` | 15,004,697,000.00 |
| `diluted_shares_as_filed` | 15,004,697,000.00 |
| `shares_scale_applied` | 1 |
| `cover_shares` | 14,776,353,000.00 |
| `cover_shares_date` | 2025-10-17 |
| `cover_shares_scale_applied` | 1 |
| `shares_outstanding_as_filed` | 14,776,353,000.00 |
| `shares_source` | 'companyfacts_cover' |
| `shares_outstanding` | 14,776,353,000.00 |
| `split_check_method` | 'restated_fact' |
| `split_ref_adsh` | '0000320193-26-000020' |
| `split_ref_tag` | 'CommonStockSharesOutstanding' |
| `split_share_ratio` | 1 |
| `split_factor` | 1 |
| `split_suspected` | false |
| `split_unconfirmed` | false |
| `market_cap` | 3,977,350,937,010.00 |
| `size_bucket` | 'large' |
| `pe_ratio` | 36.0818 |
| `pe_meaningful` | true |
| `pe_extreme` | false |
| `ps_ratio` | 9.55724 |
| `ps_extreme` | false |

### What changed along the way

| Field | Source | Bronze | Silver | Gold |
|---|---|---|---|---|
| CIK | fsds.sub.cik = '320193'; Mongo _id = '0000320193', JSON cik = 320,193 | '320193'; JSON line _id '0000320193' | fsds_sub.cik = '0000320193' (cik_int = 320193); companyfacts_companies.cik = '0000320193' | '0000320193' |
| Company name | FSDS 'APPLE INC'; companyfacts entityName 'Apple Inc.' | 'APPLE INC' | entity_name_normalized = 'APPLE INC.' | 'Apple Inc.' |
| Ticker | fsds.sub.instance 'aapl-20250927_htm.xml'; prices.daily 'AAPL.US' | instance 'aapl-20250927_htm.xml'; Stooq 'AAPL.US' | instance_ticker_raw 'aapl' -> instance_ticker 'AAPL'; Stooq ticker 'AAPL' | 'AAPL' (ticker_match 'exact', exchange 'Nasdaq' from Stooq folder) |
| Cover-page shares | Mongo facts.dei.EntityCommonStockSharesOutstanding with accn = adsh: 14,776,353,000.00 (end '2025-10-17', 1 value(s)) | same value in the JSON line: 14,776,353,000.00 | companyfacts_facts.val = [14,776,353,000.000000] (decimal) | cover_shares 14,776,353,000.00; shares_source 'companyfacts_cover' |
| Form | '10-K' | '10-K' | '10-K' | '10-K' |
| Period | '20250930' (text) | '20250930' | 2025-09-30 (DATE) | 2025-09-30 |
| Filed | '20251031' (text) | '20251031' | 2025-10-31 (DATE) | 2025-10-31 |
| Accepted (ET wall-clock) | '2025-10-31 06:01:00.0' (text) | '2025-10-31 06:01:00.0' | 2025-10-31T06:01:00 (TIMESTAMP, digits unchanged) | 2025-10-31T06:01:00 (TIMESTAMP_NTZ); after the 16:00 close: false; reaction_date 2025-10-31 |
| SIC | FSDS '3571' (text) | '3571' | sic = 3571 (int) | 3571, '35 Industrial & Commercial Machinery & Computer Equipment', 'Manufacturing' |

### Gold values recomputed by hand from the source rows above

| Gold table | Field | From source values | Gold | Match |
|---|---|---|---|---|
| `filing_returns` | `ticker` | 'AAPL' | 'AAPL' | yes |
| `filing_returns` | `ticker_match` | 'exact' | 'exact' | yes |
| `filing_returns` | `exchange` | 'Nasdaq' | 'Nasdaq' | yes |
| `filing_returns` | `sic_major_group` | '35 Industrial & Commercial Machinery & Computer Equipment' | '35 Industrial & Commercial Machinery & Computer Equipment' | yes |
| `filing_returns` | `instance_ticker` | 'AAPL' | 'AAPL' | yes |
| `filing_returns` | `accepted` | 2025-10-31T06:01:00 | 2025-10-31T06:01:00 | yes |
| `filing_returns` | `accepted_after_close` | false | false | yes |
| `filing_returns` | `reaction_date` | 2025-10-31 | 2025-10-31 | yes |
| `filing_returns` | `revenue_tag` | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | yes |
| `filing_returns` | `revenue_current` | 416,161,000,000.00 | 416,161,000,000.00 | yes |
| `filing_returns` | `revenue_prior_year` | 391,035,000,000.00 | 391,035,000,000.00 | yes |
| `filing_returns` | `revenue_yoy_growth` | 0.0642551 | 0.0642551 | yes |
| `filing_returns` | `net_income_current` | 112,010,000,000.00 | 112,010,000,000.00 | yes |
| `filing_returns` | `net_income_prior_year` | 93,736,000,000.00 | 93,736,000,000.00 | yes |
| `filing_returns` | `net_income_yoy_growth` | 0.194952 | 0.194952 | yes |
| `filing_returns` | `base_price_date` | 2025-10-30 | 2025-10-30 | yes |
| `filing_returns` | `base_close` | 270.197 | 270.197 | yes |
| `filing_returns` | `ret_1d` | -0.00380093 | -0.00380093 | yes |
| `filing_returns` | `ret_5d` | -0.00601043 | -0.00601043 | yes |
| `filing_returns` | `ret_30d` | 0.02634 | 0.02634 | yes |
| `filing_returns` | `cover_shares` | 14,776,353,000.00 | 14,776,353,000.00 | yes |
| `filing_returns` | `cover_shares_scale_applied` | 1 | 1 | yes |
| `filing_returns` | `shares_source` | 'companyfacts_cover' | 'companyfacts_cover' | yes |
| `filing_returns` | `shares_split_factor` | 1 | 1 | yes |
| `filing_returns` | `shares_outstanding` | 14,776,353,000.00 | 14,776,353,000.00 | yes |
| `filing_returns` | `market_cap_at_filing` | 3,992,526,251,541.00 | 3,992,526,251,541.00 | yes |
| `filing_returns` | `size_bucket` | 'large' | 'large' | yes |
| `company_valuation` | `ticker` | 'AAPL' | 'AAPL' | yes |
| `company_valuation` | `ticker_match` | 'exact' | 'exact' | yes |
| `company_valuation` | `exchange` | 'Nasdaq' | 'Nasdaq' | yes |
| `company_valuation` | `sic_major_group` | '35 Industrial & Commercial Machinery & Computer Equipment' | '35 Industrial & Commercial Machinery & Computer Equipment' | yes |
| `company_valuation` | `accepted` | 2025-10-31T06:01:00 | 2025-10-31T06:01:00 | yes |
| `company_valuation` | `accepted_after_close` | false | false | yes |
| `company_valuation` | `reaction_date` | 2025-10-31 | 2025-10-31 | yes |
| `company_valuation` | `price_date` | 2025-10-31 | 2025-10-31 | yes |
| `company_valuation` | `price` | 269.17 | 269.17 | yes |
| `company_valuation` | `eps_diluted_as_filed` | 7.46 | 7.46 | yes |
| `company_valuation` | `eps_diluted` | 7.46 | 7.46 | yes |
| `company_valuation` | `revenue_annual` | 416,161,000,000.00 | 416,161,000,000.00 | yes |
| `company_valuation` | `net_income_annual` | 112,010,000,000.00 | 112,010,000,000.00 | yes |
| `company_valuation` | `shares_scale_applied` | 1 | 1 | yes |
| `company_valuation` | `diluted_shares_as_filed` | 15,004,697,000.00 | 15,004,697,000.00 | yes |
| `company_valuation` | `split_check_method` | 'restated_fact' | 'restated_fact' | yes |
| `company_valuation` | `split_ref_adsh` | '0000320193-26-000020' | '0000320193-26-000020' | yes |
| `company_valuation` | `split_ref_tag` | 'CommonStockSharesOutstanding' | 'CommonStockSharesOutstanding' | yes |
| `company_valuation` | `split_share_ratio` | 1 | 1 | yes |
| `company_valuation` | `split_factor` | 1 | 1 | yes |
| `company_valuation` | `split_unconfirmed` | false | false | yes |
| `company_valuation` | `diluted_shares` | 15,004,697,000.00 | 15,004,697,000.00 | yes |
| `company_valuation` | `cover_shares` | 14,776,353,000.00 | 14,776,353,000.00 | yes |
| `company_valuation` | `cover_shares_scale_applied` | 1 | 1 | yes |
| `company_valuation` | `shares_outstanding_as_filed` | 14,776,353,000.00 | 14,776,353,000.00 | yes |
| `company_valuation` | `shares_source` | 'companyfacts_cover' | 'companyfacts_cover' | yes |
| `company_valuation` | `shares_outstanding` | 14,776,353,000.00 | 14,776,353,000.00 | yes |
| `company_valuation` | `market_cap` | 3,977,350,937,010.00 | 3,977,350,937,010.00 | yes |
| `company_valuation` | `size_bucket` | 'large' | 'large' | yes |
| `company_valuation` | `pe_ratio` | 36.0818 | 36.0818 | yes |
| `company_valuation` | `pe_extreme` | false | false | yes |
| `company_valuation` | `ps_ratio` | 9.55724 | 9.55724 | yes |

---

## Trace 2: Microsoft FY2026 Q3 10-Q -> gold.filing_returns

Quarterly filing: revenue and net income for the quarter and the same quarter a year earlier, and the Stooq closes behind ret_1d/5d/30d. The adsh prefix is the filing agent's CIK, not Microsoft's, so the cik join must come from fsds_sub; the companyfacts shares fact is matched on accn = adsh within cik 0000789019.

adsh `0001193125-26-191507`, cik `0000789019`, ticker `MSFT`, form 10-Q, target `gold.filing_returns`

### Hop 1: source systems (raw text as loaded by bootstrap)

**PostgreSQL `fsds.sub`** (selected columns)

| field | value |
|---|---|
| `adsh` | '0001193125-26-191507' |
| `cik` | '789019' |
| `name` | 'MICROSOFT CORP' |
| `sic` | '7372' |
| `form` | '10-Q' |
| `period` | '20260331' |
| `fy` | '2026' |
| `fp` | 'Q3' |
| `filed` | '20260429' |
| `accepted` | '2026-04-29 16:06:00.0' |
| `instance` | 'msft-20260331_htm.xml' |
| `source_quarter` | '2026q2' |

**PostgreSQL `fsds.num`**: company-level facts for the configured tags, current period and prior year

| role | tag | version | ddate | qtrs | uom | segments | coreg | value | source_quarter |
|---|---|---|---|---|---|---|---|---|---|
| current | 'CommonStockSharesOutstanding' | 'us-gaap/2025' | '20260331' | '0' | 'shares' | NULL | NULL | '7429000000.0000' | '2026q2' |
| current | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20260331' | '1' | 'USD' | NULL | NULL | '4.2700' | '2026q2' |
| prior year | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20250331' | '1' | 'USD' | NULL | NULL | '3.4600' | '2026q2' |
| current | 'NetIncomeLoss' | 'us-gaap/2025' | '20260331' | '1' | 'USD' | NULL | NULL | '31778000000.0000' | '2026q2' |
| prior year | 'NetIncomeLoss' | 'us-gaap/2025' | '20250331' | '1' | 'USD' | NULL | NULL | '25824000000.0000' | '2026q2' |
| current | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20260331' | '1' | 'USD' | NULL | NULL | '82886000000.0000' | '2026q2' |
| prior year | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20250331' | '1' | 'USD' | NULL | NULL | '70066000000.0000' | '2026q2' |
| current | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20260331' | '1' | 'shares' | NULL | NULL | '7445000000.0000' | '2026q2' |
| prior year | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20250331' | '1' | 'shares' | NULL | NULL | '7461000000.0000' | '2026q2' |

**MongoDB `edgar.companyfacts`** document `_id = 0000789019` (top-level fields and sizes)

| field | value |
|---|---|
| `_id` | '0000789019' |
| `cik` | 789,019 |
| `entityName` | 'MICROSOFT CORP' |
| `taxonomies` | ['dei', 'ecd', 'ffd', 'us-gaap'] |
| `tags` | 578 |
| `facts.dei.EntityCommonStockSharesOutstanding.units.shares values (all filings)` | 69 |

Cover-page shares in that document: `facts.dei.EntityCommonStockSharesOutstanding.units.shares[]` elements with `accn = '0001193125-26-191507'` (gold uses the latest `end`)

| end | val | accn | fy | fp | form | filed | frame |
|---|---|---|---|---|---|---|---|
| '2026-04-23' | 7,428,434,704 | '0001193125-26-191507' | 2026 | 'Q3' | '10-Q' | '2026-04-29' | 'CY2026Q1I' |

**Ticker from the instance file name**: `msft-20260331_htm.xml` -> prefix `MSFT` -> Stooq `MSFT` (exact match; raw Stooq ticker MSFT.US). The company's ticker comes from its latest in-scope filing whose prefix matches Stooq: `0001193125-26-323660`.

**PostgreSQL `prices.daily`**: the closes the gold job uses (base = last close before the reaction date, day k = k-th trading day on/after it; reaction date = acceptance date, or the next day if accepted at/after 16:00 ET)

| pick | ticker | date | close | source_file |
|---|---|---|---|---|
| base | 'MSFT.US' | '20260429' | '421.932' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 1 | 'MSFT.US' | '20260430' | '405.351' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 5 | 'MSFT.US' | '20260506' | '411.494' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 30 | 'MSFT.US' | '20260611' | '388.856' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |

### Hop 2: bronze (raw files in S3)

- `fsds_sub`: `s3://ds4300-lake/raw/fsds_sub/2026-12-12/part-20261212T150748Z-acbbc6-00000.parquet`, identical to source in all columns: yes
- `fsds_num`: 94 rows for this adsh/tags, identical to source: yes
- `edgar_companyfacts`: `s3://ds4300-lake/raw/edgar_companyfacts/2026-12-12/part-20261212T150832Z-5ec347-00010.jsonl.gz` (one JSON line of 4,937,977 characters), document identical to Mongo: yes; cover-page shares for this accn in the line: 7,428,434,704.00
- `stooq_prices`: 487 rows for `MSFT.US`, identical to source: yes

Bronze `fsds_sub` row (every column is still a string):

| field | value |
|---|---|
| `adsh` | '0001193125-26-191507' |
| `cik` | '789019' |
| `name` | 'MICROSOFT CORP' |
| `sic` | '7372' |
| `form` | '10-Q' |
| `period` | '20260331' |
| `fy` | '2026' |
| `fp` | 'Q3' |
| `filed` | '20260429' |
| `accepted` | '2026-04-29 16:06:00.0' |
| `instance` | 'msft-20260331_htm.xml' |
| `source_quarter` | '2026q2' |

Bronze `fsds_num` rows:

| object | tag | version | ddate | qtrs | uom | segments | coreg | value | source_quarter |
|---|---|---|---|---|---|---|---|---|---|
| part-20261212T150748Z-b0fb79-00008.parquet | 'CommonStockSharesOutstanding' | 'us-gaap/2025' | '20260331' | '0' | 'shares' | NULL | NULL | '7429000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20250331' | '1' | 'USD' | NULL | NULL | '3.4600' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20260331' | '1' | 'USD' | NULL | NULL | '4.2700' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'NetIncomeLoss' | 'us-gaap/2025' | '20250331' | '1' | 'USD' | NULL | NULL | '25824000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'NetIncomeLoss' | 'us-gaap/2025' | '20260331' | '1' | 'USD' | NULL | NULL | '31778000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20250331' | '1' | 'USD' | NULL | NULL | '70066000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20260331' | '1' | 'USD' | NULL | NULL | '82886000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20250331' | '1' | 'shares' | NULL | NULL | '7461000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00008.parquet | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | '20260331' | '1' | 'shares' | NULL | NULL | '7445000000.0000' | '2026q2' |

Bronze `stooq_prices` rows:

| pick | object | ticker | date | close | source_file |
|---|---|---|---|---|---|
| base | part-20261212T150824Z-fc44d3-00001.parquet | 'MSFT.US' | '20260429' | '421.932' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 1 | part-20261212T150824Z-fc44d3-00001.parquet | 'MSFT.US' | '20260430' | '405.351' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 5 | part-20261212T150824Z-fc44d3-00001.parquet | 'MSFT.US' | '20260506' | '411.494' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 30 | part-20261212T150824Z-fc44d3-00001.parquet | 'MSFT.US' | '20260611' | '388.856' | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |

### Hop 3: silver (typed and normalized Iceberg tables)

**`silver.fsds_sub`**

| field | value |
|---|---|
| `adsh` | '0001193125-26-191507' |
| `cik` | '0000789019' |
| `cik_int` | 789,019 |
| `name` | 'MICROSOFT CORP' |
| `name_normalized` | 'MICROSOFT CORP' |
| `sic` | 7372 |
| `form` | '10-Q' |
| `period` | 2026-03-31 |
| `fy` | 2026 |
| `fp` | 'Q3' |
| `filed` | 2026-04-29 |
| `accepted` | 2026-04-29T16:06:00 |
| `instance` | 'msft-20260331_htm.xml' |
| `instance_ticker_raw` | 'msft' |
| `instance_ticker` | 'MSFT' |
| `source_quarter` | '2026q2' |
| `is_duplicate` | false |

**`silver.fsds_num`** (segments/coreg NULL = company level; `ddate` DATE, `value` decimal)

| adsh | tag | version | ddate | qtrs | uom | segments | coreg | value | is_duplicate |
|---|---|---|---|---|---|---|---|---|---|
| '0001193125-26-191507' | 'CommonStockSharesOutstanding' | 'us-gaap/2025' | 2026-03-31 | 0 | 'shares' | NULL | NULL | 7,429,000,000.0000 | false |
| '0001193125-26-191507' | 'EarningsPerShareDiluted' | 'us-gaap/2025' | 2025-03-31 | 1 | 'USD' | NULL | NULL | 3.4600 | false |
| '0001193125-26-191507' | 'EarningsPerShareDiluted' | 'us-gaap/2025' | 2026-03-31 | 1 | 'USD' | NULL | NULL | 4.2700 | false |
| '0001193125-26-191507' | 'NetIncomeLoss' | 'us-gaap/2025' | 2025-03-31 | 1 | 'USD' | NULL | NULL | 25,824,000,000.0000 | false |
| '0001193125-26-191507' | 'NetIncomeLoss' | 'us-gaap/2025' | 2026-03-31 | 1 | 'USD' | NULL | NULL | 31,778,000,000.0000 | false |
| '0001193125-26-191507' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | 2025-03-31 | 1 | 'USD' | NULL | NULL | 70,066,000,000.0000 | false |
| '0001193125-26-191507' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | 2026-03-31 | 1 | 'USD' | NULL | NULL | 82,886,000,000.0000 | false |
| '0001193125-26-191507' | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | 2025-03-31 | 1 | 'shares' | NULL | NULL | 7,461,000,000.0000 | false |
| '0001193125-26-191507' | 'WeightedAverageNumberOfDilutedSharesOutstanding' | 'us-gaap/2025' | 2026-03-31 | 1 | 'shares' | NULL | NULL | 7,445,000,000.0000 | false |

**`silver.companyfacts_companies`**

| field | value |
|---|---|
| `cik` | '0000789019' |
| `cik_int` | 789,019 |
| `entity_name` | 'MICROSOFT CORP' |
| `entity_name_normalized` | 'MICROSOFT CORP' |
| `taxonomy_count` | 4 |
| `tag_count` | 578 |
| `fact_count` | 33,058 |
| `facts_in_scope` | 3854 |
| `is_duplicate` | false |

**`silver.companyfacts_facts`** rows for `dei:EntityCommonStockSharesOutstanding` with `accn = adsh` (exploded from facts -> taxonomy -> tag -> units -> values[]; dates typed, `val` decimal)

| cik | taxonomy | tag | unit | period_start | period_end | val | accn | fy | fp | form | filed | frame | is_duplicate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| '0000789019' | 'dei' | 'EntityCommonStockSharesOutstanding' | 'shares' | NULL | 2026-04-23 | 7,428,434,704.000000 | '0001193125-26-191507' | 2026 | 'Q3' | '10-Q' | 2026-04-29 | 'CY2026Q1I' | false |

Split factor for share counts: the company's latest in-scope 10-K `0001193125-26-323660` has split_factor 1; applied to this filing's share count: 1.

**`silver.stooq_prices`**

| pick | ticker | ticker_raw | trade_date | close | source_file |
|---|---|---|---|---|---|
| base | 'MSFT' | 'MSFT.US' | 2026-04-29 | 421.932 | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 1 | 'MSFT' | 'MSFT.US' | 2026-04-30 | 405.351 | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 5 | 'MSFT' | 'MSFT.US' | 2026-05-06 | 411.494 | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |
| day 30 | 'MSFT' | 'MSFT.US' | 2026-06-11 | 388.856 | 'data/daily/us/nasdaq stocks/2/msft.us.txt' |

### Hop 4: gold

**`gold.filing_returns`**

| field | value |
|---|---|
| `adsh` | '0001193125-26-191507' |
| `cik` | '0000789019' |
| `company_name` | 'MICROSOFT CORP' |
| `ticker` | 'MSFT' |
| `exchange` | 'Nasdaq' |
| `ticker_match` | 'exact' |
| `instance_ticker` | 'MSFT' |
| `sic` | 7372 |
| `sic_major_group` | '73 Business Services' |
| `sic_division` | 'Services' |
| `form` | '10-Q' |
| `fy` | 2026 |
| `fp` | 'Q3' |
| `period` | 2026-03-31 |
| `filed` | 2026-04-29 |
| `accepted` | 2026-04-29T16:06:00 |
| `accepted_after_close` | true |
| `reaction_date` | 2026-04-30 |
| `revenue_tag` | 'RevenueFromContractWithCustomerExcludingAssessedTax' |
| `revenue_current` | 82,886,000,000.00 |
| `revenue_prior_year` | 70,066,000,000.00 |
| `revenue_yoy_growth` | 0.18297 |
| `net_income_current` | 31,778,000,000.00 |
| `net_income_prior_year` | 25,824,000,000.00 |
| `net_income_yoy_change` | 5,954,000,000.00 |
| `net_income_yoy_growth` | 0.230561 |
| `growth_bucket` | 'both_up' |
| `base_price_date` | 2026-04-29 |
| `base_close` | 421.932 |
| `ret_1d` | -0.0392978 |
| `ret_5d` | -0.0247386 |
| `ret_30d` | -0.0783918 |
| `cover_shares` | 7,428,434,704.00 |
| `cover_shares_scale_applied` | 1 |
| `shares_source` | 'companyfacts_cover' |
| `shares_split_factor` | 1 |
| `shares_outstanding` | 7,428,434,704.00 |
| `market_cap_at_filing` | 3,134,294,311,528.13 |
| `size_bucket` | 'large' |

### What changed along the way

| Field | Source | Bronze | Silver | Gold |
|---|---|---|---|---|
| CIK | fsds.sub.cik = '789019'; Mongo _id = '0000789019', JSON cik = 789,019 | '789019'; JSON line _id '0000789019' | fsds_sub.cik = '0000789019' (cik_int = 789019); companyfacts_companies.cik = '0000789019' | '0000789019' |
| Company name | FSDS 'MICROSOFT CORP'; companyfacts entityName 'MICROSOFT CORP' | 'MICROSOFT CORP' | entity_name_normalized = 'MICROSOFT CORP' | 'MICROSOFT CORP' |
| Ticker | fsds.sub.instance 'msft-20260331_htm.xml'; prices.daily 'MSFT.US' | instance 'msft-20260331_htm.xml'; Stooq 'MSFT.US' | instance_ticker_raw 'msft' -> instance_ticker 'MSFT'; Stooq ticker 'MSFT' | 'MSFT' (ticker_match 'exact', exchange 'Nasdaq' from Stooq folder) |
| Cover-page shares | Mongo facts.dei.EntityCommonStockSharesOutstanding with accn = adsh: 7,428,434,704.00 (end '2026-04-23', 1 value(s)) | same value in the JSON line: 7,428,434,704.00 | companyfacts_facts.val = [7,428,434,704.000000] (decimal) | cover_shares 7,428,434,704.00; shares_source 'companyfacts_cover' |
| Form | '10-Q' | '10-Q' | '10-Q' | '10-Q' |
| Period | '20260331' (text) | '20260331' | 2026-03-31 (DATE) | 2026-03-31 |
| Filed | '20260429' (text) | '20260429' | 2026-04-29 (DATE) | 2026-04-29 |
| Accepted (ET wall-clock) | '2026-04-29 16:06:00.0' (text) | '2026-04-29 16:06:00.0' | 2026-04-29T16:06:00 (TIMESTAMP, digits unchanged) | 2026-04-29T16:06:00 (TIMESTAMP_NTZ); after the 16:00 close: true; reaction_date 2026-04-30 |
| SIC | FSDS '7372' (text) | '7372' | sic = 7372 (int) | 7372, '73 Business Services', 'Services' |

### Gold values recomputed by hand from the source rows above

| Gold table | Field | From source values | Gold | Match |
|---|---|---|---|---|
| `filing_returns` | `ticker` | 'MSFT' | 'MSFT' | yes |
| `filing_returns` | `ticker_match` | 'exact' | 'exact' | yes |
| `filing_returns` | `exchange` | 'Nasdaq' | 'Nasdaq' | yes |
| `filing_returns` | `sic_major_group` | '73 Business Services' | '73 Business Services' | yes |
| `filing_returns` | `instance_ticker` | 'MSFT' | 'MSFT' | yes |
| `filing_returns` | `accepted` | 2026-04-29T16:06:00 | 2026-04-29T16:06:00 | yes |
| `filing_returns` | `accepted_after_close` | true | true | yes |
| `filing_returns` | `reaction_date` | 2026-04-30 | 2026-04-30 | yes |
| `filing_returns` | `revenue_tag` | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | yes |
| `filing_returns` | `revenue_current` | 82,886,000,000.00 | 82,886,000,000.00 | yes |
| `filing_returns` | `revenue_prior_year` | 70,066,000,000.00 | 70,066,000,000.00 | yes |
| `filing_returns` | `revenue_yoy_growth` | 0.18297 | 0.18297 | yes |
| `filing_returns` | `net_income_current` | 31,778,000,000.00 | 31,778,000,000.00 | yes |
| `filing_returns` | `net_income_prior_year` | 25,824,000,000.00 | 25,824,000,000.00 | yes |
| `filing_returns` | `net_income_yoy_growth` | 0.230561 | 0.230561 | yes |
| `filing_returns` | `base_price_date` | 2026-04-29 | 2026-04-29 | yes |
| `filing_returns` | `base_close` | 421.932 | 421.932 | yes |
| `filing_returns` | `ret_1d` | -0.0392978 | -0.0392978 | yes |
| `filing_returns` | `ret_5d` | -0.0247386 | -0.0247386 | yes |
| `filing_returns` | `ret_30d` | -0.0783918 | -0.0783918 | yes |
| `filing_returns` | `cover_shares` | 7,428,434,704.00 | 7,428,434,704.00 | yes |
| `filing_returns` | `cover_shares_scale_applied` | 1 | 1 | yes |
| `filing_returns` | `shares_source` | 'companyfacts_cover' | 'companyfacts_cover' | yes |
| `filing_returns` | `shares_split_factor` | 1 | 1 | yes |
| `filing_returns` | `shares_outstanding` | 7,428,434,704.00 | 7,428,434,704.00 | yes |
| `filing_returns` | `market_cap_at_filing` | 3,134,294,311,528.13 | 3,134,294,311,528.13 | yes |
| `filing_returns` | `size_bucket` | 'large' | 'large' | yes |

---

## Trace 3: Brown-Forman FY2026 10-K (ticker BF-B) -> gold.company_valuation

Edge case: the instance file 'bfb-20260430_htm.xml' gives the prefix 'BFB', which is not a Stooq ticker; only after removing Stooq's class separator ('BF-B' -> 'BFB') does it match BF-B. Also a short CIK (14693) that must be zero-padded to '0000014693' to match the companyfacts document, and a dual-class company with no company-level cover-page share count.

adsh `0000014693-26-000024`, cik `0000014693`, ticker `BF-B`, form 10-K, target `gold.company_valuation`

### Hop 1: source systems (raw text as loaded by bootstrap)

**PostgreSQL `fsds.sub`** (selected columns)

| field | value |
|---|---|
| `adsh` | '0000014693-26-000024' |
| `cik` | '14693' |
| `name` | 'BROWN FORMAN CORP' |
| `sic` | '2080' |
| `form` | '10-K' |
| `period` | '20260430' |
| `fy` | '2026' |
| `fp` | 'FY' |
| `filed` | '20260612' |
| `accepted` | '2026-06-12 16:02:00.0' |
| `instance` | 'bfb-20260430_htm.xml' |
| `source_quarter` | '2026q2' |

**PostgreSQL `fsds.num`**: company-level facts for the configured tags, current period and prior year

| role | tag | version | ddate | qtrs | uom | segments | coreg | value | source_quarter |
|---|---|---|---|---|---|---|---|---|---|
| current | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20260430' | '4' | 'USD' | NULL | NULL | '1.5300' | '2026q2' |
| prior year | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20250430' | '4' | 'USD' | NULL | NULL | '1.8400' | '2026q2' |
| current | 'NetIncomeLoss' | 'us-gaap/2025' | '20260430' | '4' | 'USD' | NULL | NULL | '715000000.0000' | '2026q2' |
| prior year | 'NetIncomeLoss' | 'us-gaap/2025' | '20250430' | '4' | 'USD' | NULL | NULL | '869000000.0000' | '2026q2' |
| current | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20260430' | '4' | 'USD' | NULL | NULL | '3928000000.0000' | '2026q2' |
| prior year | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20250430' | '4' | 'USD' | NULL | NULL | '3975000000.0000' | '2026q2' |

**MongoDB `edgar.companyfacts`** document `_id = 0000014693` (top-level fields and sizes)

| field | value |
|---|---|
| `_id` | '0000014693' |
| `cik` | 14,693 |
| `entityName` | 'Brown-Forman Corporation' |
| `taxonomies` | ['dei', 'ecd', 'ffd', 'invest', 'us-gaap'] |
| `tags` | 474 |
| `facts.dei.EntityCommonStockSharesOutstanding.units.shares values (all filings)` | 0 |

Cover-page shares in that document: `facts.dei.EntityCommonStockSharesOutstanding.units.shares[]` elements with `accn = '0000014693-26-000024'` (gold uses the latest `end`)

_(no rows)_

**Ticker from the instance file name**: `bfb-20260430_htm.xml` -> prefix `BFB` -> Stooq `BF-B` (squashed match; raw Stooq ticker BF-B.US). The company's ticker comes from its latest in-scope filing whose prefix matches Stooq: `0000014693-26-000052`.

**PostgreSQL `prices.daily`**: the closes the gold job uses (base = last close before the reaction date, day k = k-th trading day on/after it; reaction date = acceptance date, or the next day if accepted at/after 16:00 ET)

| pick | ticker | date | close | source_file |
|---|---|---|---|---|
| base | 'BF-B.US' | '20260612' | '26.5749' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 1 | 'BF-B.US' | '20260615' | '26.5061' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 5 | 'BF-B.US' | '20260622' | '26.8209' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 30 | 'BF-B.US' | '20260728' | '28.4345' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |

### Hop 2: bronze (raw files in S3)

- `fsds_sub`: `s3://ds4300-lake/raw/fsds_sub/2026-12-12/part-20261212T150748Z-acbbc6-00000.parquet`, identical to source in all columns: yes
- `fsds_num`: 57 rows for this adsh/tags, identical to source: yes
- `edgar_companyfacts`: `s3://ds4300-lake/raw/edgar_companyfacts/2026-12-12/part-20261212T150832Z-5ec347-00000.jsonl.gz` (one JSON line of 3,166,974 characters), document identical to Mongo: yes; cover-page shares for this accn in the line: NULL
- `stooq_prices`: 487 rows for `BF-B.US`, identical to source: yes

Bronze `fsds_sub` row (every column is still a string):

| field | value |
|---|---|
| `adsh` | '0000014693-26-000024' |
| `cik` | '14693' |
| `name` | 'BROWN FORMAN CORP' |
| `sic` | '2080' |
| `form` | '10-K' |
| `period` | '20260430' |
| `fy` | '2026' |
| `fp` | 'FY' |
| `filed` | '20260612' |
| `accepted` | '2026-06-12 16:02:00.0' |
| `instance` | 'bfb-20260430_htm.xml' |
| `source_quarter` | '2026q2' |

Bronze `fsds_num` rows:

| object | tag | version | ddate | qtrs | uom | segments | coreg | value | source_quarter |
|---|---|---|---|---|---|---|---|---|---|
| part-20261212T150748Z-b0fb79-00007.parquet | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20250430' | '4' | 'USD' | NULL | NULL | '1.8400' | '2026q2' |
| part-20261212T150748Z-b0fb79-00007.parquet | 'EarningsPerShareDiluted' | 'us-gaap/2025' | '20260430' | '4' | 'USD' | NULL | NULL | '1.5300' | '2026q2' |
| part-20261212T150748Z-b0fb79-00007.parquet | 'NetIncomeLoss' | 'us-gaap/2025' | '20250430' | '4' | 'USD' | NULL | NULL | '869000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00007.parquet | 'NetIncomeLoss' | 'us-gaap/2025' | '20260430' | '4' | 'USD' | NULL | NULL | '715000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00007.parquet | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20250430' | '4' | 'USD' | NULL | NULL | '3975000000.0000' | '2026q2' |
| part-20261212T150748Z-b0fb79-00007.parquet | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | '20260430' | '4' | 'USD' | NULL | NULL | '3928000000.0000' | '2026q2' |

Bronze `stooq_prices` rows:

| pick | object | ticker | date | close | source_file |
|---|---|---|---|---|---|
| base | part-20261212T150824Z-fc44d3-00001.parquet | 'BF-B.US' | '20260612' | '26.5749' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 1 | part-20261212T150824Z-fc44d3-00001.parquet | 'BF-B.US' | '20260615' | '26.5061' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 5 | part-20261212T150824Z-fc44d3-00001.parquet | 'BF-B.US' | '20260622' | '26.8209' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 30 | part-20261212T150824Z-fc44d3-00001.parquet | 'BF-B.US' | '20260728' | '28.4345' | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |

### Hop 3: silver (typed and normalized Iceberg tables)

**`silver.fsds_sub`**

| field | value |
|---|---|
| `adsh` | '0000014693-26-000024' |
| `cik` | '0000014693' |
| `cik_int` | 14,693 |
| `name` | 'BROWN FORMAN CORP' |
| `name_normalized` | 'BROWN FORMAN CORP' |
| `sic` | 2080 |
| `form` | '10-K' |
| `period` | 2026-04-30 |
| `fy` | 2026 |
| `fp` | 'FY' |
| `filed` | 2026-06-12 |
| `accepted` | 2026-06-12T16:02:00 |
| `instance` | 'bfb-20260430_htm.xml' |
| `instance_ticker_raw` | 'bfb' |
| `instance_ticker` | 'BFB' |
| `source_quarter` | '2026q2' |
| `is_duplicate` | false |

**`silver.fsds_num`** (segments/coreg NULL = company level; `ddate` DATE, `value` decimal)

| adsh | tag | version | ddate | qtrs | uom | segments | coreg | value | is_duplicate |
|---|---|---|---|---|---|---|---|---|---|
| '0000014693-26-000024' | 'EarningsPerShareDiluted' | 'us-gaap/2025' | 2025-04-30 | 4 | 'USD' | NULL | NULL | 1.8400 | false |
| '0000014693-26-000024' | 'EarningsPerShareDiluted' | 'us-gaap/2025' | 2026-04-30 | 4 | 'USD' | NULL | NULL | 1.5300 | false |
| '0000014693-26-000024' | 'NetIncomeLoss' | 'us-gaap/2025' | 2025-04-30 | 4 | 'USD' | NULL | NULL | 869,000,000.0000 | false |
| '0000014693-26-000024' | 'NetIncomeLoss' | 'us-gaap/2025' | 2026-04-30 | 4 | 'USD' | NULL | NULL | 715,000,000.0000 | false |
| '0000014693-26-000024' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | 2025-04-30 | 4 | 'USD' | NULL | NULL | 3,975,000,000.0000 | false |
| '0000014693-26-000024' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'us-gaap/2025' | 2026-04-30 | 4 | 'USD' | NULL | NULL | 3,928,000,000.0000 | false |

**`silver.companyfacts_companies`**

| field | value |
|---|---|
| `cik` | '0000014693' |
| `cik_int` | 14,693 |
| `entity_name` | 'Brown-Forman Corporation' |
| `entity_name_normalized` | 'BROWN-FORMAN CORPORATION' |
| `taxonomy_count` | 5 |
| `tag_count` | 474 |
| `fact_count` | 21,205 |
| `facts_in_scope` | 2988 |
| `is_duplicate` | false |

**`silver.companyfacts_facts`** rows for `dei:EntityCommonStockSharesOutstanding` with `accn = adsh` (exploded from facts -> taxonomy -> tag -> units -> values[]; dates typed, `val` decimal)

_(no rows)_

Split factor for share counts: the company's latest in-scope 10-K `0000014693-26-000024` has split_factor 1; applied to this filing's share count: 1.

**`silver.stooq_prices`**

| pick | ticker | ticker_raw | trade_date | close | source_file |
|---|---|---|---|---|---|
| base | 'BF-B' | 'BF-B.US' | 2026-06-12 | 26.5749 | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 1 | 'BF-B' | 'BF-B.US' | 2026-06-15 | 26.5061 | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 5 | 'BF-B' | 'BF-B.US' | 2026-06-22 | 26.8209 | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |
| day 30 | 'BF-B' | 'BF-B.US' | 2026-07-28 | 28.4345 | 'data/daily/us/nyse stocks/1/bf-b.us.txt' |

### Hop 4: gold

**`gold.filing_returns`**

| field | value |
|---|---|
| `adsh` | '0000014693-26-000024' |
| `cik` | '0000014693' |
| `company_name` | 'Brown-Forman Corporation' |
| `ticker` | 'BF-B' |
| `exchange` | 'NYSE' |
| `ticker_match` | 'squashed' |
| `instance_ticker` | 'BFB' |
| `sic` | 2080 |
| `sic_major_group` | '20 Food & Kindred Products' |
| `sic_division` | 'Manufacturing' |
| `form` | '10-K' |
| `fy` | 2026 |
| `fp` | 'FY' |
| `period` | 2026-04-30 |
| `filed` | 2026-06-12 |
| `accepted` | 2026-06-12T16:02:00 |
| `accepted_after_close` | true |
| `reaction_date` | 2026-06-13 |
| `revenue_tag` | 'RevenueFromContractWithCustomerExcludingAssessedTax' |
| `revenue_current` | 3,928,000,000.00 |
| `revenue_prior_year` | 3,975,000,000.00 |
| `revenue_yoy_growth` | -0.0118239 |
| `net_income_current` | 715,000,000.00 |
| `net_income_prior_year` | 869,000,000.00 |
| `net_income_yoy_change` | -154,000,000.00 |
| `net_income_yoy_growth` | -0.177215 |
| `growth_bucket` | 'both_down' |
| `base_price_date` | 2026-06-12 |
| `base_close` | 26.5749 |
| `ret_1d` | -0.00258891 |
| `ret_5d` | 0.00925686 |
| `ret_30d` | 0.0699758 |
| `cover_shares` | NULL |
| `cover_shares_scale_applied` | NULL |
| `shares_source` | NULL |
| `shares_split_factor` | 1 |
| `shares_outstanding` | NULL |
| `market_cap_at_filing` | NULL |
| `size_bucket` | 'unknown' |

**`gold.company_valuation`**

| field | value |
|---|---|
| `cik` | '0000014693' |
| `name` | 'Brown-Forman Corporation' |
| `ticker` | 'BF-B' |
| `exchange` | 'NYSE' |
| `ticker_match` | 'squashed' |
| `sic` | 2080 |
| `sic_major_group` | '20 Food & Kindred Products' |
| `sic_division` | 'Manufacturing' |
| `adsh` | '0000014693-26-000024' |
| `fy` | 2026 |
| `period` | 2026-04-30 |
| `filed` | 2026-06-12 |
| `accepted` | 2026-06-12T16:02:00 |
| `accepted_after_close` | true |
| `reaction_date` | 2026-06-13 |
| `price_date` | 2026-06-15 |
| `price` | 26.5061 |
| `eps_diluted` | 1.53 |
| `eps_diluted_as_filed` | 1.53 |
| `revenue_annual` | 3,928,000,000.00 |
| `net_income_annual` | 715,000,000.00 |
| `diluted_shares` | NULL |
| `diluted_shares_as_filed` | NULL |
| `shares_scale_applied` | 1 |
| `cover_shares` | NULL |
| `cover_shares_date` | NULL |
| `cover_shares_scale_applied` | NULL |
| `shares_outstanding_as_filed` | NULL |
| `shares_source` | NULL |
| `shares_outstanding` | NULL |
| `split_check_method` | 'none' |
| `split_ref_adsh` | NULL |
| `split_ref_tag` | NULL |
| `split_share_ratio` | NULL |
| `split_factor` | 1 |
| `split_suspected` | false |
| `split_unconfirmed` | false |
| `market_cap` | NULL |
| `size_bucket` | 'unknown' |
| `pe_ratio` | 17.3242 |
| `pe_meaningful` | true |
| `pe_extreme` | false |
| `ps_ratio` | NULL |
| `ps_extreme` | NULL |

### What changed along the way

| Field | Source | Bronze | Silver | Gold |
|---|---|---|---|---|
| CIK | fsds.sub.cik = '14693'; Mongo _id = '0000014693', JSON cik = 14,693 | '14693'; JSON line _id '0000014693' | fsds_sub.cik = '0000014693' (cik_int = 14693); companyfacts_companies.cik = '0000014693' | '0000014693' |
| Company name | FSDS 'BROWN FORMAN CORP'; companyfacts entityName 'Brown-Forman Corporation' | 'BROWN FORMAN CORP' | entity_name_normalized = 'BROWN-FORMAN CORPORATION' | 'Brown-Forman Corporation' |
| Ticker | fsds.sub.instance 'bfb-20260430_htm.xml'; prices.daily 'BF-B.US' | instance 'bfb-20260430_htm.xml'; Stooq 'BF-B.US' | instance_ticker_raw 'bfb' -> instance_ticker 'BFB'; Stooq ticker 'BF-B' | 'BF-B' (ticker_match 'squashed', exchange 'NYSE' from Stooq folder) |
| Cover-page shares | Mongo facts.dei.EntityCommonStockSharesOutstanding with accn = adsh: NULL (end NULL, 0 value(s)) | same value in the JSON line: NULL | companyfacts_facts.val = [] (decimal) | cover_shares NULL; shares_source NULL |
| Form | '10-K' | '10-K' | '10-K' | '10-K' |
| Period | '20260430' (text) | '20260430' | 2026-04-30 (DATE) | 2026-04-30 |
| Filed | '20260612' (text) | '20260612' | 2026-06-12 (DATE) | 2026-06-12 |
| Accepted (ET wall-clock) | '2026-06-12 16:02:00.0' (text) | '2026-06-12 16:02:00.0' | 2026-06-12T16:02:00 (TIMESTAMP, digits unchanged) | 2026-06-12T16:02:00 (TIMESTAMP_NTZ); after the 16:00 close: true; reaction_date 2026-06-13 |
| SIC | FSDS '2080' (text) | '2080' | sic = 2080 (int) | 2080, '20 Food & Kindred Products', 'Manufacturing' |

### Gold values recomputed by hand from the source rows above

| Gold table | Field | From source values | Gold | Match |
|---|---|---|---|---|
| `filing_returns` | `ticker` | 'BF-B' | 'BF-B' | yes |
| `filing_returns` | `ticker_match` | 'squashed' | 'squashed' | yes |
| `filing_returns` | `exchange` | 'NYSE' | 'NYSE' | yes |
| `filing_returns` | `sic_major_group` | '20 Food & Kindred Products' | '20 Food & Kindred Products' | yes |
| `filing_returns` | `instance_ticker` | 'BFB' | 'BFB' | yes |
| `filing_returns` | `accepted` | 2026-06-12T16:02:00 | 2026-06-12T16:02:00 | yes |
| `filing_returns` | `accepted_after_close` | true | true | yes |
| `filing_returns` | `reaction_date` | 2026-06-13 | 2026-06-13 | yes |
| `filing_returns` | `revenue_tag` | 'RevenueFromContractWithCustomerExcludingAssessedTax' | 'RevenueFromContractWithCustomerExcludingAssessedTax' | yes |
| `filing_returns` | `revenue_current` | 3,928,000,000.00 | 3,928,000,000.00 | yes |
| `filing_returns` | `revenue_prior_year` | 3,975,000,000.00 | 3,975,000,000.00 | yes |
| `filing_returns` | `revenue_yoy_growth` | -0.0118239 | -0.0118239 | yes |
| `filing_returns` | `net_income_current` | 715,000,000.00 | 715,000,000.00 | yes |
| `filing_returns` | `net_income_prior_year` | 869,000,000.00 | 869,000,000.00 | yes |
| `filing_returns` | `net_income_yoy_growth` | -0.177215 | -0.177215 | yes |
| `filing_returns` | `base_price_date` | 2026-06-12 | 2026-06-12 | yes |
| `filing_returns` | `base_close` | 26.5749 | 26.5749 | yes |
| `filing_returns` | `ret_1d` | -0.00258891 | -0.00258891 | yes |
| `filing_returns` | `ret_5d` | 0.00925686 | 0.00925686 | yes |
| `filing_returns` | `ret_30d` | 0.0699758 | 0.0699758 | yes |
| `filing_returns` | `cover_shares` | NULL | NULL | yes |
| `filing_returns` | `cover_shares_scale_applied` | NULL | NULL | yes |
| `filing_returns` | `shares_source` | NULL | NULL | yes |
| `filing_returns` | `shares_split_factor` | 1 | 1 | yes |
| `filing_returns` | `shares_outstanding` | NULL | NULL | yes |
| `filing_returns` | `market_cap_at_filing` | NULL | NULL | yes |
| `filing_returns` | `size_bucket` | 'unknown' | 'unknown' | yes |
| `company_valuation` | `ticker` | 'BF-B' | 'BF-B' | yes |
| `company_valuation` | `ticker_match` | 'squashed' | 'squashed' | yes |
| `company_valuation` | `exchange` | 'NYSE' | 'NYSE' | yes |
| `company_valuation` | `sic_major_group` | '20 Food & Kindred Products' | '20 Food & Kindred Products' | yes |
| `company_valuation` | `accepted` | 2026-06-12T16:02:00 | 2026-06-12T16:02:00 | yes |
| `company_valuation` | `accepted_after_close` | true | true | yes |
| `company_valuation` | `reaction_date` | 2026-06-13 | 2026-06-13 | yes |
| `company_valuation` | `price_date` | 2026-06-15 | 2026-06-15 | yes |
| `company_valuation` | `price` | 26.5061 | 26.5061 | yes |
| `company_valuation` | `eps_diluted_as_filed` | 1.53 | 1.53 | yes |
| `company_valuation` | `eps_diluted` | 1.53 | 1.53 | yes |
| `company_valuation` | `revenue_annual` | 3,928,000,000.00 | 3,928,000,000.00 | yes |
| `company_valuation` | `net_income_annual` | 715,000,000.00 | 715,000,000.00 | yes |
| `company_valuation` | `shares_scale_applied` | 1 | 1 | yes |
| `company_valuation` | `diluted_shares_as_filed` | NULL | NULL | yes |
| `company_valuation` | `split_check_method` | 'none' | 'none' | yes |
| `company_valuation` | `split_ref_adsh` | NULL | NULL | yes |
| `company_valuation` | `split_ref_tag` | NULL | NULL | yes |
| `company_valuation` | `split_share_ratio` | NULL | NULL | yes |
| `company_valuation` | `split_factor` | 1 | 1 | yes |
| `company_valuation` | `split_unconfirmed` | false | false | yes |
| `company_valuation` | `diluted_shares` | NULL | NULL | yes |
| `company_valuation` | `cover_shares` | NULL | NULL | yes |
| `company_valuation` | `cover_shares_scale_applied` | NULL | NULL | yes |
| `company_valuation` | `shares_outstanding_as_filed` | NULL | NULL | yes |
| `company_valuation` | `shares_source` | NULL | NULL | yes |
| `company_valuation` | `shares_outstanding` | NULL | NULL | yes |
| `company_valuation` | `market_cap` | NULL | NULL | yes |
| `company_valuation` | `size_bucket` | 'unknown' | 'unknown' | yes |
| `company_valuation` | `pe_ratio` | 17.3242 | 17.3242 | yes |
| `company_valuation` | `pe_extreme` | false | false | yes |
| `company_valuation` | `ps_ratio` | NULL | NULL | yes |
