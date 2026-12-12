# Step 7: Athena Query Results

Generated 2026-12-12T15:25:28+00:00 by `athena/serve.py` (the `serve` compose service) against Floci's Athena. Each query below is saved as an Athena named query; results are also in `s3://ds4300-lake/athena-results/` and `docs/step7_results/<query>.csv`.

## Glue Data Catalog

Iceberg tables in Glue database `gold` (registered by Spark's Iceberg `GlueCatalog` in Step 5):

| Table | Type | Format | Location | Columns |
|---|---|---|---|---|
| `gold.filing_returns` | EXTERNAL_TABLE | ICEBERG | `s3://ds4300-lake/warehouse/gold.db/filing_returns` | 39 |
| `gold.company_valuation` | EXTERNAL_TABLE | ICEBERG | `s3://ds4300-lake/warehouse/gold.db/company_valuation` | 44 |

## `q1_growth_effect_by_industry`

Q1: Within each industry division, the 30-day return of 'both_up' filings minus 'both_down' filings (the growth effect).

| sic_division | both_up_filings | both_down_filings | both_up_avg_ret_30d_pct | both_down_avg_ret_30d_pct | growth_effect_pct_pts |
|---|---|---|---|---|---|
| Construction | 64 | 57 | 2.69 | -4.62 | 7.31 |
| Services | 1015 | 241 | 1.13 | -4.5 | 5.62 |
| Mining | 129 | 98 | 3.45 | -1.18 | 4.63 |
| Finance, Insurance & Real Estate | 772 | 175 | 0.41 | -3.68 | 4.08 |
| Wholesale Trade | 111 | 34 | -2.24 | -6.18 | 3.94 |
| Retail Trade | 265 | 91 | 0.84 | -2.13 | 2.97 |
| Manufacturing | 1795 | 677 | 2.64 | 0.59 | 2.05 |
| Transportation, Communications & Utilities | 287 | 105 | 1.46 | 4.7 | -3.23 |

<details><summary>SQL</summary>

```sql
-- Q1: Within each industry division, the 30-day return of 'both_up' filings minus 'both_down' filings (the growth effect).
WITH base AS (
  SELECT coalesce(nullif(sic_division, ''), 'Unclassified') AS sic_division, growth_bucket, ret_30d
  FROM gold.filing_returns
  WHERE ret_30d IS NOT NULL
    AND growth_bucket IN ('both_up', 'both_down')
)
SELECT sic_division,
       sum(CASE WHEN growth_bucket = 'both_up' THEN 1 ELSE 0 END)                   AS both_up_filings,
       sum(CASE WHEN growth_bucket = 'both_down' THEN 1 ELSE 0 END)                 AS both_down_filings,
       round(100 * avg(CASE WHEN growth_bucket = 'both_up' THEN ret_30d END), 2)    AS both_up_avg_ret_30d_pct,
       round(100 * avg(CASE WHEN growth_bucket = 'both_down' THEN ret_30d END), 2)  AS both_down_avg_ret_30d_pct,
       round(100 * (avg(CASE WHEN growth_bucket = 'both_up' THEN ret_30d END)
                  - avg(CASE WHEN growth_bucket = 'both_down' THEN ret_30d END)), 2) AS growth_effect_pct_pts
FROM base
GROUP BY sic_division
HAVING sum(CASE WHEN growth_bucket = 'both_up' THEN 1 ELSE 0 END) >= 20
   AND sum(CASE WHEN growth_bucket = 'both_down' THEN 1 ELSE 0 END) >= 20
ORDER BY growth_effect_pct_pts DESC
```
</details>

## `q1_growth_effect_by_size`

Q1 by company size: within each size bucket (market cap at filing: small < $2B, mid $2-10B, large >= $10B), avg 1/5/30-day returns and % positive for 'both_up' vs 'both_down' filings, and the growth effect (both_up minus both_down, percentage points).

| size_bucket | both_up_filings | both_down_filings | both_up_avg_ret_1d_pct | both_down_avg_ret_1d_pct | effect_1d_pct_pts | effect_5d_pct_pts | both_up_avg_ret_30d_pct | both_down_avg_ret_30d_pct | effect_30d_pct_pts | both_up_pct_positive_30d | both_down_pct_positive_30d |
|---|---|---|---|---|---|---|---|---|---|---|---|
| small | 1624 | 925 | 1.53 | -1.8 | 3.33 | 4.45 | 3.81 | -1.19 | 5.01 | 51.5 | 43.8 |
| mid | 1296 | 363 | 0.65 | -0.84 | 1.49 | 1.75 | 0.75 | -0.5 | 1.25 | 48.3 | 50.1 |
| large | 1418 | 150 | 0.09 | -0.59 | 0.68 | 1.1 | -0.05 | -2.42 | 2.37 | 45.9 | 42.7 |

<details><summary>SQL</summary>

```sql
-- Q1 by company size: within each size bucket (market cap at filing: small < $2B, mid $2-10B, large >= $10B), avg 1/5/30-day returns and % positive for 'both_up' vs 'both_down' filings, and the growth effect (both_up minus both_down, percentage points).
WITH base AS (
  SELECT size_bucket, growth_bucket, ret_1d, ret_5d, ret_30d
  FROM gold.filing_returns
  WHERE ret_30d IS NOT NULL
    AND growth_bucket IN ('both_up', 'both_down')
    AND size_bucket <> 'unknown'
),
agg AS (
  SELECT size_bucket,
         sum(CASE WHEN growth_bucket = 'both_up' THEN 1 ELSE 0 END)                  AS up_n,
         sum(CASE WHEN growth_bucket = 'both_down' THEN 1 ELSE 0 END)                AS down_n,
         avg(CASE WHEN growth_bucket = 'both_up' THEN ret_1d END)                    AS up_1d,
         avg(CASE WHEN growth_bucket = 'both_down' THEN ret_1d END)                  AS down_1d,
         avg(CASE WHEN growth_bucket = 'both_up' THEN ret_5d END)                    AS up_5d,
         avg(CASE WHEN growth_bucket = 'both_down' THEN ret_5d END)                  AS down_5d,
         avg(CASE WHEN growth_bucket = 'both_up' THEN ret_30d END)                   AS up_30d,
         avg(CASE WHEN growth_bucket = 'both_down' THEN ret_30d END)                 AS down_30d,
         avg(CASE WHEN growth_bucket = 'both_up' THEN (CASE WHEN ret_30d > 0 THEN 1.0 ELSE 0.0 END) END)   AS up_pos_30d,
         avg(CASE WHEN growth_bucket = 'both_down' THEN (CASE WHEN ret_30d > 0 THEN 1.0 ELSE 0.0 END) END) AS down_pos_30d
  FROM base
  GROUP BY size_bucket
)
SELECT size_bucket,
       up_n                                  AS both_up_filings,
       down_n                                AS both_down_filings,
       round(100 * up_1d, 2)                 AS both_up_avg_ret_1d_pct,
       round(100 * down_1d, 2)               AS both_down_avg_ret_1d_pct,
       round(100 * (up_1d - down_1d), 2)     AS effect_1d_pct_pts,
       round(100 * (up_5d - down_5d), 2)     AS effect_5d_pct_pts,
       round(100 * up_30d, 2)                AS both_up_avg_ret_30d_pct,
       round(100 * down_30d, 2)              AS both_down_avg_ret_30d_pct,
       round(100 * (up_30d - down_30d), 2)   AS effect_30d_pct_pts,
       round(100 * up_pos_30d, 1)            AS both_up_pct_positive_30d,
       round(100 * down_pos_30d, 1)          AS both_down_pct_positive_30d
FROM agg
ORDER BY CASE size_bucket WHEN 'small' THEN 1 WHEN 'mid' THEN 2 WHEN 'large' THEN 3 ELSE 4 END
```
</details>

## `q1_returns_by_growth_bucket`

Q1: Average and median post-filing stock returns by earnings-growth bucket (revenue and net income both up / mixed / both down).

| growth_bucket | filings | avg_ret_1d_pct | avg_ret_5d_pct | avg_ret_30d_pct | median_ret_30d_pct | pct_positive_30d |
|---|---|---|---|---|---|---|
| both_up | 4454 | 0.8 | 1.01 | 1.61 | -0.3 | 48.8 |
| mixed | 3406 | -0.44 | -0.64 | 0.33 | -1.35 | 45.7 |
| both_down | 1492 | -1.44 | -1.92 | -1.12 | -2.15 | 45.0 |

<details><summary>SQL</summary>

```sql
-- Q1: Average and median post-filing stock returns by earnings-growth bucket (revenue and net income both up / mixed / both down).
WITH base AS (
  SELECT growth_bucket, ret_1d, ret_5d, ret_30d
  FROM gold.filing_returns
  WHERE ret_30d IS NOT NULL
    AND growth_bucket <> 'insufficient_data'
),
ranked AS (
  SELECT growth_bucket, ret_30d,
         row_number() OVER (PARTITION BY growth_bucket ORDER BY ret_30d) AS rn,
         count(*) OVER (PARTITION BY growth_bucket) AS n
  FROM base
),
medians AS (
  SELECT growth_bucket,
         avg(CASE WHEN rn IN (floor((n + 1) / 2.0), floor((n + 2) / 2.0)) THEN ret_30d END) AS median_ret_30d
  FROM ranked
  GROUP BY growth_bucket
)
SELECT b.growth_bucket,
       count(*)                                                   AS filings,
       round(100 * avg(b.ret_1d), 2)                              AS avg_ret_1d_pct,
       round(100 * avg(b.ret_5d), 2)                              AS avg_ret_5d_pct,
       round(100 * avg(b.ret_30d), 2)                             AS avg_ret_30d_pct,
       round(100 * max(m.median_ret_30d), 2)                      AS median_ret_30d_pct,
       round(100 * avg(CASE WHEN b.ret_30d > 0 THEN 1.0 ELSE 0.0 END), 1) AS pct_positive_30d
FROM base b
JOIN medians m ON m.growth_bucket = b.growth_bucket
GROUP BY b.growth_bucket
ORDER BY avg_ret_30d_pct DESC
```
</details>

## `q1_returns_by_revenue_growth_quintile`

Q1: Post-filing returns by revenue-growth quintile (1 = slowest YoY revenue growth, 5 = fastest).

| growth_quintile | filings | min_rev_growth_pct | max_rev_growth_pct | avg_ret_1d_pct | avg_ret_5d_pct | avg_ret_30d_pct | pct_positive_30d |
|---|---|---|---|---|---|---|---|
| 1 | 1965 | -1547.4 | -3.0 | -1.23 | -1.55 | -0.5 | 44.5 |
| 2 | 1965 | -3.0 | 4.4 | 0.03 | -0.2 | 0.37 | 47.6 |
| 3 | 1965 | 4.4 | 10.6 | 0.03 | -0.18 | -0.18 | 46.8 |
| 4 | 1965 | 10.6 | 24.1 | 0.53 | 1.01 | 1.88 | 49.1 |
| 5 | 1964 | 24.1 | 257493.3 | 0.82 | 0.91 | 2.2 | 47.8 |

<details><summary>SQL</summary>

```sql
-- Q1: Post-filing returns by revenue-growth quintile (1 = slowest YoY revenue growth, 5 = fastest).
WITH base AS (
  SELECT revenue_yoy_growth, ret_1d, ret_5d, ret_30d,
         ntile(5) OVER (ORDER BY revenue_yoy_growth) AS growth_quintile
  FROM gold.filing_returns
  WHERE ret_30d IS NOT NULL
    AND revenue_yoy_growth IS NOT NULL
)
SELECT growth_quintile,
       count(*)                                                   AS filings,
       round(100 * min(revenue_yoy_growth), 1)                    AS min_rev_growth_pct,
       round(100 * max(revenue_yoy_growth), 1)                    AS max_rev_growth_pct,
       round(100 * avg(ret_1d), 2)                                AS avg_ret_1d_pct,
       round(100 * avg(ret_5d), 2)                                AS avg_ret_5d_pct,
       round(100 * avg(ret_30d), 2)                               AS avg_ret_30d_pct,
       round(100 * avg(CASE WHEN ret_30d > 0 THEN 1.0 ELSE 0.0 END), 1) AS pct_positive_30d
FROM base
GROUP BY growth_quintile
ORDER BY growth_quintile
```
</details>

## `q2_most_expensive_industries`

Q2: The 15 most expensive industries (SIC major group, at least 10 profitable companies) by median P/E.

| sic_major_group | sic_division | companies | median_pe | min_pe | max_pe |
|---|---|---|---|---|---|
| 79 Amusement & Recreation Services | Services | 13 | 43.68 | 11.16 | 470.0 |
| 16 Heavy Construction other than Building | Construction | 11 | 37.69 | 12.92 | 429.42 |
| 36 Electronic & Other Electrical Equipment | Manufacturing | 80 | 34.41 | 5.09 | 884.0 |
| 51 Wholesale Trade - Nondurable Goods | Wholesale Trade | 17 | 33.15 | 8.9 | 126.02 |
| 38 Measuring, Analyzing & Controlling Instruments; Medical & Optical Goods | Manufacturing | 77 | 32.67 | 3.77 | 193.45 |
| 70 Hotels & Other Lodging Places | Services | 13 | 32.31 | 13.94 | 226.09 |
| 35 Industrial & Commercial Machinery & Computer Equipment | Manufacturing | 87 | 29.09 | 2.76 | 826.62 |
| 58 Eating & Drinking Places | Retail Trade | 26 | 27.13 | 8.63 | 158.65 |
| 37 Transportation Equipment | Manufacturing | 46 | 25.64 | 2.22 | 697.54 |
| 87 Engineering, Accounting, Research & Management Services | Services | 25 | 25.51 | 11.16 | 402.82 |
| 67 Holding & Other Investment Offices | Finance, Insurance & Real Estate | 114 | 24.47 | 3.02 | 777.93 |
| 73 Business Services | Services | 190 | 24.36 | 1.7 | 563.43 |
| 20 Food & Kindred Products | Manufacturing | 30 | 23.93 | 2.11 | 914.85 |
| 30 Rubber & Miscellaneous Plastics Products | Manufacturing | 12 | 23.79 | 14.33 | 143.11 |
| 34 Fabricated Metal Products | Manufacturing | 29 | 23.05 | 12.83 | 344.49 |

<details><summary>SQL</summary>

```sql
-- Q2: The 15 most expensive industries (SIC major group, at least 10 profitable companies) by median P/E.
WITH pe AS (
  SELECT sic_major_group, sic_division, pe_ratio,
         row_number() OVER (PARTITION BY sic_major_group ORDER BY pe_ratio) AS rn,
         count(*) OVER (PARTITION BY sic_major_group) AS n
  FROM gold.company_valuation
  WHERE pe_meaningful AND NOT pe_extreme AND sic_major_group IS NOT NULL
)
SELECT sic_major_group,
       max(sic_division) AS sic_division,
       max(n)            AS companies,
       round(avg(CASE WHEN rn IN (floor((n + 1) / 2.0), floor((n + 2) / 2.0)) THEN pe_ratio END), 2) AS median_pe,
       round(min(pe_ratio), 2) AS min_pe,
       round(max(pe_ratio), 2) AS max_pe
FROM pe
GROUP BY sic_major_group
HAVING max(n) >= 10
ORDER BY median_pe DESC
LIMIT 15
```
</details>

## `q2_valuation_by_exchange`

Q2: Median P/E and P/S by listing exchange, plus the share of companies (with reported EPS) that are unprofitable (EPS <= 0).

| exchange | companies | companies_with_eps | pct_unprofitable | median_pe | median_ps |
|---|---|---|---|---|---|
| NYSE | 1366 | 1246 | 22.3 | 21.62 | 1.78 |
| Nasdaq | 1855 | 1678 | 49.0 | 18.74 | 2.28 |
| NYSE MKT | 101 | 82 | 59.8 | 17.43 | 1.57 |

<details><summary>SQL</summary>

```sql
-- Q2: Median P/E and P/S by listing exchange, plus the share of companies (with reported EPS) that are unprofitable (EPS <= 0).
WITH base AS (
  SELECT coalesce(nullif(exchange, ''), 'Unknown') AS exchange, pe_ratio, ps_ratio, pe_meaningful, pe_extreme, ps_extreme
  FROM gold.company_valuation
),
pe AS (
  SELECT exchange, pe_ratio,
         row_number() OVER (PARTITION BY exchange ORDER BY pe_ratio) AS rn,
         count(*) OVER (PARTITION BY exchange) AS n
  FROM base WHERE pe_meaningful AND NOT pe_extreme
),
ps AS (
  SELECT exchange, ps_ratio,
         row_number() OVER (PARTITION BY exchange ORDER BY ps_ratio) AS rn,
         count(*) OVER (PARTITION BY exchange) AS n
  FROM base WHERE ps_ratio IS NOT NULL AND NOT ps_extreme
),
pe_med AS (
  SELECT exchange, avg(CASE WHEN rn IN (floor((n + 1) / 2.0), floor((n + 2) / 2.0)) THEN pe_ratio END) AS median_pe
  FROM pe GROUP BY exchange
),
ps_med AS (
  SELECT exchange, avg(CASE WHEN rn IN (floor((n + 1) / 2.0), floor((n + 2) / 2.0)) THEN ps_ratio END) AS median_ps
  FROM ps GROUP BY exchange
)
SELECT b.exchange,
       count(*)                                                                AS companies,
       sum(CASE WHEN b.pe_meaningful IS NOT NULL THEN 1 ELSE 0 END)            AS companies_with_eps,
       round(100 * avg(CASE WHEN b.pe_meaningful IS NULL THEN NULL WHEN b.pe_meaningful THEN 0.0 ELSE 1.0 END), 1) AS pct_unprofitable,
       round(max(p.median_pe), 2)                                              AS median_pe,
       round(max(s.median_ps), 2)                                              AS median_ps
FROM base b
LEFT JOIN pe_med p ON p.exchange = b.exchange
LEFT JOIN ps_med s ON s.exchange = b.exchange
GROUP BY b.exchange
HAVING sum(CASE WHEN b.pe_meaningful IS NOT NULL THEN 1 ELSE 0 END) >= 10
ORDER BY median_pe DESC
```
</details>

## `q2_valuation_by_industry_division`

Q2: Median P/E and P/S by industry division (SIC), as of each company's latest 10-K. Excludes non-meaningful (EPS <= 0) and extreme ratios.

| sic_division | companies_with_pe | median_pe | companies_with_ps | median_ps |
|---|---|---|---|---|
| Construction | 35 | 26.43 | 36 | 0.98 |
| Manufacturing | 567 | 25.36 | 952 | 2.49 |
| Services | 291 | 23.56 | 474 | 1.87 |
| Wholesale Trade | 44 | 23.2 | 55 | 0.58 |
| Transportation, Communications & Utilities | 140 | 21.29 | 168 | 1.69 |
| Retail Trade | 112 | 20.87 | 139 | 0.62 |
| Mining | 60 | 20.2 | 88 | 1.77 |
| Agriculture, Forestry & Fishing | 6 | 19.08 | 11 | 0.67 |
| Finance, Insurance & Real Estate | 541 | 13.32 | 374 | 2.62 |
| Unclassified | 31 | 8.82 |  |  |

<details><summary>SQL</summary>

```sql
-- Q2: Median P/E and P/S by industry division (SIC), as of each company's latest 10-K. Excludes non-meaningful (EPS <= 0) and extreme ratios.
WITH pe AS (
  SELECT coalesce(nullif(sic_division, ''), 'Unclassified') AS sic_division, pe_ratio,
         row_number() OVER (PARTITION BY coalesce(nullif(sic_division, ''), 'Unclassified') ORDER BY pe_ratio) AS rn,
         count(*) OVER (PARTITION BY coalesce(nullif(sic_division, ''), 'Unclassified')) AS n
  FROM gold.company_valuation
  WHERE pe_meaningful AND NOT pe_extreme
),
ps AS (
  SELECT coalesce(nullif(sic_division, ''), 'Unclassified') AS sic_division, ps_ratio,
         row_number() OVER (PARTITION BY coalesce(nullif(sic_division, ''), 'Unclassified') ORDER BY ps_ratio) AS rn,
         count(*) OVER (PARTITION BY coalesce(nullif(sic_division, ''), 'Unclassified')) AS n
  FROM gold.company_valuation
  WHERE ps_ratio IS NOT NULL AND NOT ps_extreme
),
pe_med AS (
  SELECT sic_division, max(n) AS companies_with_pe,
         avg(CASE WHEN rn IN (floor((n + 1) / 2.0), floor((n + 2) / 2.0)) THEN pe_ratio END) AS median_pe
  FROM pe GROUP BY sic_division
),
ps_med AS (
  SELECT sic_division, max(n) AS companies_with_ps,
         avg(CASE WHEN rn IN (floor((n + 1) / 2.0), floor((n + 2) / 2.0)) THEN ps_ratio END) AS median_ps
  FROM ps GROUP BY sic_division
)
SELECT p.sic_division,
       p.companies_with_pe,
       round(p.median_pe, 2) AS median_pe,
       s.companies_with_ps,
       round(s.median_ps, 2) AS median_ps
FROM pe_med p
LEFT JOIN ps_med s ON s.sic_division = p.sic_division
ORDER BY median_pe DESC
```
</details>

