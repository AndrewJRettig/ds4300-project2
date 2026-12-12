# Step 4 Cleaning Counts

Generated 2026-12-12T15:18:32+00:00 by `spark/jobs/silver.py` in 362.3 s. Iceberg catalog `lake` (type `glue`), namespace `silver`, warehouse `s3://ds4300-lake/warehouse/` on http://floci:4566. Full detail: [step4_cleaning_counts.json](step4_cleaning_counts.json).

Exact duplicates of the raw source rows (every column except the lineage column identical, compared as the original strings) are removed first; rows whose raw values differ but become identical after typing (e.g. beyond decimal(28,4) scale, blank vs NULL) are removed next and counted separately. Rows that share a natural key but differ elsewhere are kept and flagged (`is_duplicate`, `dup_count`). The raw-duplicate count is re-derived independently from the bronze files by Step 6 (`validate.py`).

| Silver table | Bronze load | Rows in | Exact raw dups removed | Collapsed after typing | Rows out | In = out + removed + collapsed | Natural key | Rows flagged (key dup) | Keys duplicated | NULL key rows |
|---|---|---|---|---|---|---|---|---|---|---|
| `lake.silver.fsds_sub` | 2026-12-12 | 26,703 | 0 | 0 | 26,703 | yes | `adsh` | 0 | 0 | 0 |
| `lake.silver.fsds_num` | 2026-12-12 | 15,038,040 | 3 | 0 | 15,038,037 | yes | `adsh, tag, version, ddate, qtrs, uom, segments, coreg` | 252 | 126 | 0 |
| `lake.silver.stooq_prices` | 2026-12-12 | 3,573,628 | 0 | 0 | 3,573,628 | yes | `ticker, trade_date` | 0 | 0 | 0 |
| `lake.silver.companyfacts_companies` | 2026-12-12 | 6,027 | 0 | 0 | 6,027 | yes | `cik` | 0 | 0 | 0 |
| `lake.silver.companyfacts_facts` | 2026-12-12 | 14,256,069 | 0 | 0 | 14,256,069 | yes | `cik, taxonomy, tag, unit, accn, period_start, period_end` | 0 | 0 | 0 |

## Normalization fixes

| Table | Fix | Count |
|---|---|---|
| `fsds_sub` | cik padded | 26,703 |
| `fsds_sub` | name whitespace fixed | 4 |
| `fsds_sub` | fye padded | 0 |
| `fsds_sub` | zipba leading zero restored | 1 |
| `fsds_sub` | zipma leading zero restored | 0 |
| `fsds_sub` | names with diacritics stripped | 0 |
| `fsds_sub` | instance ticker null | 0 |
| `fsds_sub` | instance ticker trailing date stripped | 1,502 |
| `fsds_num` | segments empty to null | 0 |
| `fsds_num` | coreg empty to null | 0 |
| `fsds_num` | footnote empty to null | 0 |
| `fsds_num` | value null in source | 678,963 |
| `fsds_num` | value rounded beyond 4 decimals | 0 |
| `fsds_num` | value scientific notation | 0 |
| `stooq_prices` | distinct raw tickers | 9,506 |
| `stooq_prices` | raw tickers with us suffix stripped | 9,506 |
| `stooq_prices` | raw tickers with separator changed | 0 |
| `stooq_prices` | raw tickers preferred underscore to dash p | 378 |
| `stooq_prices` | raw tickers null after normalization | 0 |
| `stooq_prices` | distinct normalized tickers | 9,506 |
| `stooq_prices` | normalized tickers from more than one raw ticker | 0 |
| `companyfacts_companies` | cik json number padded | 4,533 |
| `companyfacts_companies` | cik json string already padded | 1,492 |
| `companyfacts_companies` | cik json missing taken from id | 2 |
| `companyfacts_companies` | id differs from padded cik | 0 |
| `companyfacts_companies` | names with diacritics stripped | 250 |
| `companyfacts_companies` | name whitespace fixed | 47 |
| `companyfacts_facts` | val rounded beyond 6 decimals | 1,786 |
| `companyfacts_facts` | val scientific notation | 43,730 |
| `companyfacts_facts` | frame null | 6,688,358 |
| `companyfacts_facts` | start null instant fact | 5,917,286 |
| `fsds_num` | duplicated keys whose `value` differs | 126 |

## Type-cast failures (non-blank source value that became NULL)

31 typed columns checked; 0 with failures.

## companyfacts: exploded fact values and the scope filter

Every value under `facts.<taxonomy>.<tag>.units.<unit>[]` of every document is one potential row. Only values with `filed >= 2025-01-01` (taxonomies: all) are exploded into `companyfacts_facts` (`[silver.companyfacts]`); the rest are counted here, so values in documents = filtered + rows in, and rows in = rows out + exact dups + collapsed.

| Fact values in documents | Filtered out (filed before the cutoff) | Exploded (rows in) | Rows out |
|---|---|---|---|
| 79,272,079 | 65,016,010 | 14,256,069 | 14,256,069 |

Natural-key duplicates whose `val` differs: 0 keys.

## Stooq tickers that collapse to the same normalized ticker

0 normalized tickers.

## Join-key checks across silver tables

| Check | Count |
|---|---|
| fsds distinct ciks | 7,293 |
| fsds ciks with an in scope 10k 10q | 6,028 |
| in scope ciks found in companyfacts companies | 6,027 |
| companyfacts companies found in fsds | 6,027 |
| in scope filings | 22,363 |
| in scope filings with a cover shares fact for their accn | 18,737 |
| in scope filings with an instance ticker | 22,363 |
| in scope filings whose instance ticker is a stooq ticker | 13,288 |
