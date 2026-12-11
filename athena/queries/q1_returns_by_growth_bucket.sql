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
