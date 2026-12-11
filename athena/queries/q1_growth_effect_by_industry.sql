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
