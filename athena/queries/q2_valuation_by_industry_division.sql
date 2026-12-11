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
