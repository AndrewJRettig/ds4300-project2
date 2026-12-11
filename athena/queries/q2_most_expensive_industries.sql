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
