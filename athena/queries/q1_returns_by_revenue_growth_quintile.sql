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
