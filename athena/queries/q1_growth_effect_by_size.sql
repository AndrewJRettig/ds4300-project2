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
