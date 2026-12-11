# Step 7: Serve via Athena

## Setup

| Requirement | How it's met |
|---|---|
| Register the curated tables in the Glue Data Catalog | `gold.filing_returns` and `gold.company_valuation` are written by Spark through Iceberg's `GlueCatalog` (Step 5), so they're registered in Glue at write time as `ICEBERG` tables at `s3://ds4300-lake/warehouse/gold.db/...`. `athena/serve.py` confirms both are present (and fails if not) and lists them in [step7_query_results.md](step7_query_results.md). |
| 3+ Athena views or saved queries | **7 saved (named) queries**, 4 for Q1 (incl. `q1_growth_effect_by_size`) and 3 for Q2, from `athena/queries/*.sql`. `serve.py` saves each with `CreateNamedQuery` (replacing any older query of the same name, so reruns don't duplicate), deletes saved queries on the `gold` database whose `.sql` file no longer exists (and their stale CSVs), then runs each with `StartQueryExecution`. |
| Include the query results | [step7_query_results.md](step7_query_results.md) (generated tables plus the SQL), `step7_results/<query>.csv`, and Athena's own output in `s3://ds4300-lake/athena-results/`. |
| Answer the business questions | Below. |

Everything runs as the last compose service, `serve`, after `validate` succeeds.

### Floci specifics

- **Athena on Floci executes queries with DuckDB**, in a helper container (`floci-aws-duck`) that Floci starts itself. That's why the `floci` service mounts `/var/run/docker.sock`.
- **Views aren't supported.** `CREATE VIEW` reports success but creates nothing: the view never appears in Glue and can't be queried. We therefore use **saved queries**, which the assignment allows ("views or saved queries").
- **Glue columns must match the table.** Floci's engine reads each gold table's column list from Glue. Iceberg's `GlueCatalog` keeps columns removed by a schema change in the Glue entry (flagged non-current), so after the redesign (e.g. `sic_description` → `sic_major_group`) every query failed with a DuckDB binder error on the removed column. `gold.py` therefore drops and recreates a gold table whose columns changed or whose Iceberg schema history has columns the new table lacks (`DROP TABLE ... PURGE`); with an unchanged schema it keeps `createOrReplace`.
- **Dialect.** Real Athena runs Trino; Floci runs DuckDB. The queries use only SQL that runs on both: standard aggregates, `CASE`, window functions (`row_number`, `count() OVER`, `ntile`), and CTEs. Medians are computed with window functions instead of `approx_percentile` (Trino) or `median` (DuckDB), so the same SQL would run unchanged on AWS Athena.

## Q1: Do earnings results move the stock, and does it depend on company size?

> For 10-K and 10-Q filings, do companies that report year-over-year growth in revenue and net income earn higher stock returns in the 1, 5, and 30 trading days after the filing, and is the effect different for small vs. large companies?

Returns are measured from each filing's **reaction date**: the trading day the market could first react, so the next trading day for filings accepted at or after the 4 pm ET close (65% of all in-scope filings; 8,945 of the 13,394 filings in `filing_returns`, or 67%). Company size is market cap at filing: the base close × the cover-page shares outstanding from **companyfacts** (`dei:EntityCommonStockSharesOutstanding`), falling back to the FSDS share count. Small < $2B, mid $2–10B, large ≥ $10B.

**Answer: yes. Filings with growth in both revenue and net income are followed by higher returns at every horizon. The effect is about four times larger for small companies than for mid- and large-caps.**

- **By growth bucket** (`q1_returns_by_growth_bucket`, 9,352 filings with full data):

  | Bucket | Filings | 1-day | 5-day | 30-day avg | 30-day median | % up after 30 days |
  |---|---|---|---|---|---|---|
  | Revenue and net income both up | 4,454 | +0.80% | +1.01% | **+1.61%** | −0.30% | 48.8% |
  | Mixed | 3,406 | −0.44% | −0.64% | +0.33% | −1.35% | 45.7% |
  | Both down | 1,492 | −1.44% | −1.92% | **−1.12%** | −2.15% | 45.0% |

  The ordering holds at every horizon. Over 30 trading days, "both up" beats "both down" by **2.7 percentage points** on average. The medians are negative for every bucket (single-stock returns are right-skewed, and the window includes market declines), but the ranking is the same.

- **By company size** (`q1_growth_effect_by_size`; effect = "both up" minus "both down", in percentage points):

  | Size | Both up / both down filings | 1-day effect | 5-day effect | 30-day effect | % up after 30 days (up vs down) |
  |---|---|---|---|---|---|
  | Small (< $2B) | 1,624 / 925 | +3.33 | +4.45 | **+5.01** | 51.5% vs 43.8% |
  | Mid ($2–10B) | 1,296 / 363 | +1.49 | +1.75 | +1.25 | 48.3% vs 50.1% |
  | Large (≥ $10B) | 1,418 / 150 | +0.68 | +1.10 | +2.37 | 45.9% vs 42.7% |

  Small companies react most strongly and keep drifting over the 30 days. That's consistent with less analyst coverage, so earnings news is more of a surprise. For large companies the 1-day effect is small (results are largely anticipated), and the large-cap 30-day figure rests on only 150 "both down" filings.

- **By revenue-growth quintile** (`q1_returns_by_revenue_growth_quintile`): average 30-day returns rise from −0.50% for the slowest growers (revenue down more than 3%) to +1.88% for 10.6–24.1% growth and +2.20% for the fastest (>24.1%).

- **By industry** (`q1_growth_effect_by_industry`): the 30-day effect is positive in 7 of 8 divisions. It's largest in Construction (+7.3 pts) and Services (+5.6), and it reverses in Transportation, Communications & Utilities (−3.2), which is dominated by regulated utilities whose growth is less of a surprise.

**Caveats.**
- Returns are raw, not market-adjusted, and the result is correlational.
- Size is unknown for 472 filings. 439 have no share count at all (mostly dual-class companies such as Brown-Forman, whose cover-page shares are reported per class and so aren't in companyfacts), and the other 33 have a share count but no base close to value it at.

## Q2: Which industries look most expensive relative to earnings and sales?

> As of each company's latest 10-K, what are the price-to-earnings and price-to-sales ratios, and how do they differ by industry (SIC) and listing exchange?

P/E = price ÷ diluted EPS (FSDS). P/S = market cap ÷ revenue, where market cap uses the **companyfacts** cover-page shares outstanding (2,861 of 3,322 companies; FSDS share counts otherwise). The price is the first close on or after the reaction date. Split-adjusted Stooq prices are reconciled with as-filed EPS and shares (39 companies with a split after their latest 10-K were detected and restated), and implausible ratios (P/E < 1 or > 1,000; extreme P/S) are flagged and excluded.

**Answer: by P/E, Construction and Manufacturing are the most expensive divisions and Finance/Insurance/Real Estate is by far the cheapest. At the industry level, amusement & recreation, heavy construction, and electronic equipment lead. On sales, Finance is the most expensive and retail/wholesale the cheapest. Nasdaq's profitable companies trade at a lower P/E but a higher P/S than NYSE's.**

- **By SIC division** (`q2_valuation_by_industry_division`; profitable companies; extreme ratios excluded):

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

  P/E and P/S disagree for a reason. Finance is the cheapest on earnings but the most expensive on sales, because a bank's or REIT's "revenue" is close to its margin. Retail and Wholesale are the cheapest on sales (≈0.6) because their margins are thin.

- **Most expensive industries** (`q2_most_expensive_industries`, 2-digit SIC major groups with ≥10 profitable companies):
  1. 79 Amusement & Recreation Services: median P/E **43.7** (13 companies)
  2. 16 Heavy Construction other than Building: 37.7 (11)
  3. 36 Electronic & Other Electrical Equipment (incl. semiconductors): 34.4 (80)
  4. 51 Wholesale Trade, Nondurable Goods: 33.2 (17)
  5. 38 Measuring, Analyzing & Controlling Instruments; Medical & Optical Goods: 32.7 (77)

- **By exchange** (`q2_valuation_by_exchange`):

  | Exchange | Companies | % unprofitable (of those with EPS) | Median P/E | Median P/S |
  |---|---|---|---|---|
  | NYSE | 1,366 | 22.3% | 21.6 | 1.78 |
  | Nasdaq | 1,855 | 49.0% | 18.7 | 2.28 |
  | NYSE MKT | 101 | 59.8% | 17.4 | 1.57 |

  Half of Nasdaq companies are unprofitable, and the market values Nasdaq companies more on sales than on current earnings, which is consistent with more growth-stage firms. NYSE companies are mostly profitable and trade at a higher multiple of earnings.

**Caveats.**
- P/E excludes unprofitable companies by definition, so it describes only the profitable part of each group.
- Small groups (e.g. 11–13 companies) are sensitive to a few names.
- Price adjustments for spin-offs and special dividends aren't reversed. The affected ratios are caught by the P/E floor and excluded.
- Coverage is the 3,322 companies whose ticker could be taken from their own filing (Dataset 1); see [step5_join_counts.md](step5_join_counts.md).
