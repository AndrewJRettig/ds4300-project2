# Step 5: Data Integration (Gold Layer)

`spark/jobs/gold.py` (the `integrate` service) joins the three silver datasets and writes two Iceberg tables to the Glue database `gold`. It also writes the join-failure accounting to [step5_join_counts.md](step5_join_counts.md) (and [.json](step5_join_counts.json)), which holds all the current counts. `spark/jobs/verify_gold.py` then checks row counts, key uniqueness, NULL keys and the ratio/return rules, and fails the service if anything is off. Settings are under `[gold]` and `[financial_tags]` in [`config/pipeline.toml`](../config/pipeline.toml).

## Joins

FSDS is the hub. companyfacts joins on CIK, and Stooq joins on the ticker derived from FSDS's own `sub.instance`.

| Join | Left key | Right key | Type | Normalization it relies on (Step 4) |
|---|---|---|---|---|
| `fsds_sub` to `companyfacts_companies` | `cik` | `cik` | inner, misses counted | both 10-digit zero-padded strings |
| `fsds_sub` to `companyfacts_facts` | `(cik, adsh)` | `(cik, accn)`, tag `dei:EntityCommonStockSharesOutstanding`, unit `shares` | left; missing falls back to the FSDS share count | same accession-number format |
| `fsds_sub` to `stooq_prices` | `instance_ticker` | `ticker`, else `ticker` with `-` removed | per filing, then one ticker per company | instance prefix uppercased and date-stripped; Stooq ticker uppercased, `.US` stripped, separators to `-` |
| `fsds_sub` to `fsds_num` | `adsh` | `adsh` | left; missing facts are NULL and counted | blanks to NULL, `ddate` DATE, `value` decimal |
| filing to prices | `ticker` + `reaction_date` | `ticker` + `trade_date` | lookup via a per-ticker trading-day index | `accepted` TIMESTAMP with ET digits, `trade_date` DATE |

## Main rules

**Filings.** Original 10-K and 10-Q filings only. Amendments are excluded because they often restate one item and their date isn't when the market first saw the results.

**Financial facts.** Company-level facts only (`segments` and `coreg` NULL), for the tags in `[financial_tags]` in USD (or `shares`), so ratios never mix a foreign-currency EPS with a USD price. The current period is `ddate = period` with `qtrs = 1` for a 10-Q and `qtrs = 4` for a 10-K. The prior year is the same tag and `qtrs` with `ddate` within 12 months +/- 7 days. Revenue uses the first of `Revenues` and `RevenueFromContractWithCustomerExcludingAssessedTax` that has a current value, and the prior year comes from the same tag. If silver's flagged duplicates disagree, the fact is excluded and counted.

**Ticker.** A filing's instance prefix matches the Stooq ticker equal to it (`exact`), else the one equal to it with `-` removed (`squashed`: `BFB` to `BF-B`). The company's ticker is the one from its most recent filing whose prefix matches, applied to all its filings. 71 Stooq tickers are claimed by more than one company (parent and subsidiary, successor registrants, or coincidences such as Alliance Laundry's `all-` vs Allstate). The ticker goes to the company with the most filings naming it, then the lowest CIK. Checked against SEC tickers from the earlier design, this is right in 56 of 68 contested cases. The exchange is the Stooq folder (Nasdaq, NYSE, NYSE MKT).

**Reaction date.** About two thirds of filings are accepted after the 16:00 ET close (8,945 of 13,394 in `filing_returns`), so `filed` would put day 1 on a close from before the filing was public. `reaction_date` is the acceptance date if accepted before 16:00 and the next calendar day otherwise.

**Returns.** `base_close` is the last close strictly before `reaction_date`. Day 1 is the first trading day on or after it, and `ret_kd = close(day k) / base_close - 1` for k = 1, 5, 30. A return is NULL if day k isn't in the snapshot yet, if the base or day-1 price is more than 7 days from the reaction date, or if the window spans more than 7 / 14 / 60 calendar days (a halt or missing days).

**Growth.** `revenue_yoy_growth` and `net_income_yoy_growth` are (current - prior) / prior, only when prior > 0. `growth_bucket` uses the sign of each change: `both_up`, `both_down`, `mixed`, or `insufficient_data` if any value is missing.

**Shares and size.** Shares outstanding come from the companyfacts cover page for the filing's accession number (11,507 of 13,394 filings, 2,861 of 3,322 companies), falling back to the FSDS diluted weighted average or shares outstanding. Some filers tag share counts 1,000x or 1,000,000x off (McDonald's 10-K reports `716.4` diluted shares). If shares x EPS doesn't reproduce net income within 25% but a rescaled count does, the count is rescaled and the factor is stored. `market_cap_at_filing = base_close x shares_outstanding`, and the size bucket is small (< $2B), mid ($2-10B), large (>= $10B) or unknown.

**Split correction (Q2).** Stooq prices are split-adjusted but 10-K EPS and shares are as filed. We compare a share-count fact in the 10-K with the same fact re-reported in the company's latest later filing. Since issuance and buybacks don't change an already-reported number, a ratio within 5% of a split factor (1.5 to 100, or its inverse) means a split, and EPS and shares are restated. Piper Sandler (4:1) moves from P/E 4.9 to 19.8. When no common fact exists, a raw share-count change is only flagged (`split_unconfirmed`), because where both tests could be run, 148 of 195 such matches were not splits (mergers and issuance move this ratio too). A split after the company's last in-scope filing can't be detected and shows up as `pe_extreme`.

**Valuation (Q2).** Each company's latest 10-K (latest `period`, then `filed`). `price` is the first close on or after its reaction date. `pe_ratio = price / eps_diluted` only if EPS > 0, and `ps_ratio = market_cap / revenue_annual` only if revenue > 0. Implausible ratios are kept and flagged: `pe_extreme` for P/E < 1 or > 1,000, `ps_extreme` for P/S > 100 or < 0.01.

**Industry.** `sic_major_group` is the 2-digit SIC major group with its name (e.g. `73 Business Services`) and `sic_division` is the SIC division (Manufacturing, Services, Finance/Insurance/Real Estate, ...), both from tables in the config.

## Gold tables

### `gold.filing_returns` (Q1)

One row is one original 10-K or 10-Q filing (one `adsh`) by a company with a Stooq-priced ticker, with its year-over-year revenue and net income change and the stock's 1, 5 and 30 trading-day returns. Filings with missing financials or prices are kept with NULLs so coverage is visible. 13,394 rows.

| Columns | Meaning |
|---|---|
| `adsh` (key), `cik`, `company_name`, `ticker`, `exchange`, `ticker_match`, `instance_ticker` | Filing, company and how its ticker was matched |
| `sic`, `sic_major_group`, `sic_division` | Industry |
| `form`, `fy`, `fp`, `period`, `filed`, `accepted`, `accepted_after_close`, `reaction_date` | Filing dates and the event date for prices |
| `revenue_tag`, `revenue_current`, `revenue_prior_year`, `revenue_yoy_growth` | Revenue and growth |
| `net_income_current`, `net_income_prior_year`, `net_income_yoy_change`, `net_income_yoy_growth` | Net income and growth |
| `growth_bucket` | `both_up`, `both_down`, `mixed`, `insufficient_data` |
| `base_price_date`, `base_close`, `ret_1d`, `ret_5d`, `ret_30d` | Base close and forward returns |
| `cover_shares`, `cover_shares_scale_applied`, `shares_source`, `shares_split_factor`, `shares_outstanding` | Share count used and where it came from |
| `market_cap_at_filing`, `size_bucket` | Size at filing |

### `gold.company_valuation` (Q2)

One row is one company (one `cik`) with a Stooq-priced ticker, valued as of its latest in-scope 10-K: the price right after the market could react, annual diluted EPS, revenue and shares (restated for a detected split), and the resulting P/E and P/S. 3,322 rows.

| Columns | Meaning |
|---|---|
| `cik` (key), `name`, `ticker`, `exchange`, `ticker_match`, `sic`, `sic_major_group`, `sic_division` | Company and industry |
| `adsh`, `fy`, `period`, `filed`, `accepted`, `accepted_after_close`, `reaction_date` | The 10-K used |
| `price_date`, `price` | First close on or after the reaction date |
| `eps_diluted`, `eps_diluted_as_filed`, `revenue_annual`, `net_income_annual` | Fundamentals |
| `diluted_shares`, `diluted_shares_as_filed`, `shares_scale_applied`, `cover_shares`, `cover_shares_date`, `cover_shares_scale_applied`, `shares_outstanding_as_filed`, `shares_source`, `shares_outstanding` | Share counts before and after scale and split fixes |
| `split_check_method`, `split_ref_adsh`, `split_ref_tag`, `split_share_ratio`, `split_factor`, `split_suspected`, `split_unconfirmed` | Split check |
| `market_cap`, `size_bucket`, `pe_ratio`, `pe_meaningful`, `pe_extreme`, `ps_ratio`, `ps_extreme` | Valuation |

## Rows that fail to join

The job counts unmatched rows on each side of every join, with example keys, in [step5_join_counts.md](step5_join_counts.md). That file also has the filing funnel (in-scope filings to companyfacts document to Stooq ticker to usable for Q1). Our hypotheses for the main buckets:

| Side | Bucket | Hypothesis |
|---|---|---|
| `fsds_sub` | CIK has no companyfacts document | The SEC has no XBRL facts for the CIK (1 filing, CIK 0001953940) |
| companies | instance prefix matches no Stooq ticker (2,541 companies) | The file isn't named after a listed ticker: 1,006 ticker-like prefixes Stooq doesn't carry (OTC names, no listed common stock), 842 prefixes with digits (CIK- or agent-generated names), 503 generic names like `form10-k_htm.xml`, 190 name abbreviations longer than 5 letters |
| companies | ticker claimed by another CIK (79 companies) | Shared prefixes; the tie-break above gives the ticker to one company |
| `stooq_prices` | ticker with no company | Foreign issuers filing 20-F/40-F, funds and SPACs without 10-K/10-Q, preferred and second share lines, prefixes that aren't the ticker |
| `companyfacts_facts` | no cover-page shares for the filing | Dual-class companies report per-class counts, which are dimensional and not in companyfacts; FSDS count used instead |
| `filing_returns` | no share count at all | Neither source has a company-level count; `size_bucket = unknown` |
| `filing_returns` | no base close, too few trading days, or window too long | Listing began after the filing, reaction date too close to the end of the snapshot, or an illiquid stock or halt |
| `fsds_num` | missing revenue or net income | Banks, insurers and REITs use other revenue tags; missing prior year for new registrants or tag changes |
| `fsds_num` | conflicting duplicate facts | Two values for the same filing/tag/period; excluded rather than guessed |
| `company_valuation` | company has no 10-K in scope | Only 10-Qs in the window |
| `company_valuation` | `pe_extreme` | Low: uncorrected split or dividend/spin-off price adjustment. High: near-zero EPS |

Compared with the submissions-API design, coverage is 3,407 companies (13,394 filings) instead of 4,394 (16,933).

## How to run

```
docker compose build integrate
docker compose run --rm --no-deps integrate
```

This runs `gold.py` and then `verify_gold.py` in about 60 seconds (peak 2.4 GiB). Both tables are written with `createOrReplace`, so reruns give identical results for the same silver input.
