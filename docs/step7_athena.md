# Step 7: Serve via Athena

## Setup

The gold tables are written by Spark through Iceberg's `GlueCatalog` (Step 5), so `gold.filing_returns` and `gold.company_valuation` are registered in the Glue Data Catalog as Iceberg tables when they are written. `athena/serve.py`, run by the last compose service `serve`, confirms both are present and fails if not.

The queries are 7 saved (named) queries in `athena/queries/*.sql`: 4 for Q1 and 3 for Q2. `serve.py` saves each with `CreateNamedQuery` (replacing an older query of the same name, so reruns don't duplicate), deletes saved queries whose `.sql` file is gone, and runs each with `StartQueryExecution`. Results are in [step7_query_results.md](step7_query_results.md) (with the SQL), in `step7_results/<query>.csv`, and in `s3://ds4300-lake/athena-results/`.

We used saved queries because Floci doesn't support views. `CREATE VIEW` reports success but the view never appears in Glue and can't be queried. The assignment allows either. Floci's Athena runs queries with DuckDB in a helper container it starts itself (hence the Docker socket mount), so the SQL sticks to features both DuckDB and Trino support: standard aggregates, `CASE`, window functions and CTEs. Medians are computed with window functions, so the same SQL should run on AWS Athena. Floci also reads each table's columns from Glue, and Glue keeps columns dropped by a schema change, so `gold.py` drops and recreates a gold table when its columns change.

## Q1: Do earnings results move the stock, and does it depend on company size?

Returns are measured from each filing's reaction date (the next trading day for filings accepted after the 4 pm ET close, which is 8,945 of the 13,394 filings in `filing_returns`). Size is market cap at filing, using the companyfacts cover-page shares where available: small < $2B, mid $2-10B, large >= $10B.

**Answer: yes. Filings with growth in both revenue and net income are followed by higher returns at every horizon, and the effect is much larger for small companies.**

By growth bucket (`q1_returns_by_growth_bucket`, 9,352 filings with full data):

| Bucket | Filings | 1-day | 5-day | 30-day avg | 30-day median | % up after 30 days |
|---|---|---|---|---|---|---|
| Both up | 4,454 | +0.80% | +1.01% | +1.61% | -0.30% | 48.8% |
| Mixed | 3,406 | -0.44% | -0.64% | +0.33% | -1.35% | 45.7% |
| Both down | 1,492 | -1.44% | -1.92% | -1.12% | -2.15% | 45.0% |

Over 30 trading days "both up" beats "both down" by **2.7 percentage points** on average. The medians are negative for every bucket because single-stock returns are skewed, but the ranking is the same.

By size (`q1_growth_effect_by_size`; effect = both up minus both down, in percentage points):

| Size | Both up / both down filings | 1-day | 5-day | 30-day | % up after 30 days (up vs down) |
|---|---|---|---|---|---|
| Small | 1,624 / 925 | +3.33 | +4.45 | **+5.01** | 51.5% vs 43.8% |
| Mid | 1,296 / 363 | +1.49 | +1.75 | +1.25 | 48.3% vs 50.1% |
| Large | 1,418 / 150 | +0.68 | +1.10 | +2.37 | 45.9% vs 42.7% |

Small companies react the most and keep drifting over 30 days, which fits with them having less analyst coverage. For large companies the 1-day effect is small, and the large-cap 30-day figure rests on only 150 "both down" filings.

By revenue growth quintile (`q1_returns_by_revenue_growth_quintile`), average 30-day returns rise from -0.50% for the slowest growers (revenue down more than 3%) to +1.88% for 10.6-24.1% growth and +2.20% above 24.1%. By industry (`q1_growth_effect_by_industry`), the 30-day effect is positive in 7 of 8 divisions, largest in Construction (+7.3 points) and Services (+5.6), and negative in Transportation, Communications & Utilities (-3.2).

These are raw returns, not market-adjusted, and the result is correlational. Size is unknown for 472 filings: 439 have no share count (mostly dual-class companies like Brown-Forman) and 33 have no base close.

## Q2: Which industries look most expensive relative to earnings and sales?

P/E = price / diluted EPS. P/S = market cap / revenue, with market cap from the companyfacts cover-page shares for 2,861 of 3,322 companies. The price is the first close on or after the 10-K's reaction date. 39 companies with a split after their latest 10-K were detected and restated, and extreme ratios are excluded.

**Answer: by P/E, Construction and Manufacturing are the most expensive divisions and Finance, Insurance & Real Estate is by far the cheapest. Finance is the most expensive on sales, and retail and wholesale the cheapest. Nasdaq companies trade at a lower P/E but a higher P/S than NYSE companies.**

By SIC division (`q2_valuation_by_industry_division`, profitable companies):

| Division | Median P/E | Median P/S |
|---|---|---|
| Construction | **26.4** | 0.98 |
| Manufacturing | 25.4 | 2.49 |
| Services | 23.6 | 1.87 |
| Wholesale Trade | 23.2 | 0.58 |
| Transportation, Communications & Utilities | 21.3 | 1.69 |
| Retail Trade | 20.9 | 0.62 |
| Mining | 20.2 | 1.77 |
| Finance, Insurance & Real Estate | **13.3** | **2.62** |

Finance is cheapest on earnings but most expensive on sales because a bank's or REIT's revenue is close to its margin. Retail and wholesale have thin margins, so their P/S is around 0.6.

The most expensive SIC major groups with at least 10 profitable companies (`q2_most_expensive_industries`) are 79 Amusement & Recreation Services (median P/E 43.7, 13 companies), 16 Heavy Construction other than Building (37.7, 11), 36 Electronic & Other Electrical Equipment (34.4, 80), 51 Wholesale Trade, Nondurable Goods (33.2, 17) and 38 Measuring, Analyzing & Controlling Instruments; Medical & Optical Goods (32.7, 77).

By exchange (`q2_valuation_by_exchange`):

| Exchange | Companies | % unprofitable (of those with EPS) | Median P/E | Median P/S |
|---|---|---|---|---|
| NYSE | 1,366 | 22.3% | 21.6 | 1.78 |
| Nasdaq | 1,855 | 49.0% | 18.7 | 2.28 |
| NYSE MKT | 101 | 59.8% | 17.4 | 1.57 |

Half of Nasdaq companies are unprofitable and the market values them more on sales, consistent with more growth-stage firms. P/E only describes profitable companies, small groups are sensitive to a few names, and coverage is limited to the 3,322 companies whose ticker could be taken from their own filings (see [step5_join_counts.md](step5_join_counts.md)).
