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
