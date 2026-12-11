# Step 5: Data Integration (Gold Layer)

`spark/jobs/gold.py` joins the three cleaned silver datasets on their normalized keys and writes two curated
Iceberg tables to the Glue database **`gold`** on Floci (warehouse `s3://ds4300-lake/warehouse/`, same catalog
`lake` as silver). It also writes the join-failure accounting to
[`step5_join_counts.md`](step5_join_counts.md) / [`.json`](step5_join_counts.json). **All counts live in those
generated files**; the numbers quoted here are from the run of 2026-12-11.
`spark/jobs/verify_gold.py` then checks the tables (row counts vs. the counts file, key uniqueness, no NULL
keys, ratio/return rules) and fails the service if anything is off.

Settings: `[gold]` and `[financial_tags]` in [`config/pipeline.toml`](../config/pipeline.toml).

## Join path

Both other datasets join **to FSDS** (the hub): companyfacts on CIK (plus accession number for the per-filing
cover-page share count), Stooq on a ticker derived from FSDS's own `sub.instance`.

```
 companyfacts_companies (B, Mongo)        fsds_sub  (A, Postgres)                         stooq_prices (C, Postgres)
 one row per CIK              ◄── cik ──  form IN ('10-K','10-Q')                         one row per (ticker, trade_date)
 entity_name                              cik  "0000320193"
                                          instance "aapl-20250927_htm.xml"
 companyfacts_facts (B)                     → instance_ticker "AAPL" ──── ticker ──────►  ticker "AAPL"  (exact)
 dei:EntityCommonStockSharesOutstanding     → "BFB" ───── ticker without '-' ─────────►  ticker "BF-B" (squashed)
 (cik, accn) ◄────── (cik, adsh) ───────  adsh                                           exchange = Stooq folder
                                            │                                              ▲
                                            ▼                                              │ reaction date → trading-day index
 fsds_num (A): company-level facts per (adsh, tag, ddate, qtrs)                            │ (last close before, k-th close on/after)
```

| Join | Left key | Right key | Type | Normalization relied on (Step 4, `silver.py`) |
|---|---|---|---|---|
| fsds_sub → companyfacts_companies | `fsds_sub.cik` | `companyfacts_companies.cik` | inner (anti-join counted) | both 10-digit zero-padded strings (`cik10`; companyfacts' JSON cik is a number, a string or missing → `_id`) |
| fsds_sub → companyfacts_facts | `(cik, adsh)` | `(cik, accn)`, tag `dei:EntityCommonStockSharesOutstanding`, unit `shares` | left (missing → FSDS share count, counted) | `accn` and `adsh` are the same accession-number format; `period_end` typed DATE |
| fsds_sub → stooq_prices | `fsds_sub.instance_ticker` | `stooq_prices.ticker`, else `regexp_replace(ticker, '-', '')` | semi-join per filing, then one ticker per company | `instance_ticker`: prefix of the instance file name, upper, trailing date removed; Stooq `norm_ticker`: upper, `.US` stripped, `.`/`/` → `-` |
| fsds_sub → fsds_num | `adsh` | `adsh` | left (missing facts → NULL, counted) | trimmed strings; `segments`/`coreg` empty → NULL, `ddate` → DATE, `value` → decimal |
| filing → prices | `ticker` + `reaction_date` (from `accepted`) | `ticker` + `trade_date` | range lookup via a per-ticker trading-day index | `accepted` typed as TIMESTAMP (ET wall-clock digits kept), `trade_date` as DATE |

## Selection rules

- **Filings in scope:** `fsds_sub.form IN ('10-K','10-Q')` (originals only; the list is `[scope].forms`, the
  single setting used by the seed download, gold and validation). Amendments (`10-K/A`, `10-Q/A`) are
  excluded: they often restate a single item, have no complete financial statements, and their filing date is
  not the date the market first saw the results. If silver flags a duplicated `adsh` (same filing in two FSDS
  quarterly files), the row from the earliest `source_quarter` is kept.
- **Company-level facts (`fsds_num`):** `segments IS NULL AND coreg IS NULL` (consolidated, not a segment or
  co-registrant), only the tags in `[financial_tags]`, each with its expected unit (`USD` for revenue, net
  income and EPS: FSDS records per-share amounts with uom `USD`, not `USD/shares`; `shares` for share counts).
  Facts in other currencies (foreign companies filing 10-Ks in CNY, CAD, ...) are excluded so ratios never mix a
  foreign-currency EPS/revenue with a USD Stooq price; those filings show up as missing financials. Values are collapsed to one per
  `(adsh, tag, ddate, qtrs)`; if silver's flagged natural-key duplicates (e.g. two taxonomy `version`s or a
  value re-published in a later FSDS quarter) **disagree**, the fact is excluded and counted
  (`conflicting duplicate facts excluded`) rather than picked arbitrarily. Identical duplicates collapse to the value.
- **Current period:** `num.ddate = sub.period` (both are month-end-rounded by the SEC) and
  `qtrs = 1` for a 10-Q (the quarter, not year-to-date) or `qtrs = 4` for a 10-K (`[gold].qtrs_by_form`). Instant facts
  (`CommonStockSharesOutstanding`) use `qtrs = 0`.
- **Prior year:** same tag and `qtrs`, `ddate` within `add_months(period, -12) ± 7 days`
  (`prior_year_tolerance_days`; covers 52/53-week fiscal years); closest date wins.
- **Revenue:** the first tag in `[financial_tags].revenue` (`Revenues`, then
  `RevenueFromContractWithCustomerExcludingAssessedTax`) that has a current-period value; the prior-year value
  is taken from **the same tag**, so growth never compares two different definitions. The tag used is stored in
  `revenue_tag`. Net income and diluted EPS follow the same rule over every tag listed in
  `[financial_tags].net_income` / `.eps_diluted` (currently one tag each: `NetIncomeLoss`, `EarningsPerShareDiluted`).
- **Ticker (from `fsds_sub.instance`):** every filing's instance file name gives a prefix (`aapl-20250927_htm.xml`
  → `AAPL`; Step 4). A filing matches the Stooq ticker equal to the prefix (`exact`), else the Stooq ticker that
  equals it once its `-` are removed (`squashed`: `BFB` → `BF-B`, `BRKA` → `BRK-A`, `CRDA` → `CRD-A`); several such
  Stooq tickers would be `ambiguous` (alphabetically first used, counted; 0 occur). The **company's ticker** is the
  one of its most recent in-scope filing whose prefix matches (`ticker_match` says how), applied to all its filings.
  Using the latest *matching* filing rather than simply the latest filing: 3,486 companies have a matching prefix in
  some filing but only 3,443 in their latest one (some filers switch between a ticker-named and a generic file name
  such as `form10-q_htm.xml`; 335 gold filings take the company ticker from another filing), and for the 9
  filings whose own prefix names a different Stooq ticker (a ticker change during the window, e.g. AEye LIDR → AEYE)
  the current ticker wins, which is the one Stooq's snapshot files the prices under.
- **Shared prefixes:** 71 Stooq tickers are claimed by more than one company (a parent and its subsidiary or
  operating partnership: Lumen / Qwest / Level 3 all file as `lumn-`; successor registrants after a merger; an
  unrelated filer whose name abbreviation is someone's ticker: Alliance Laundry `all-` vs Allstate). The ticker stays
  with the company with the most filings naming it, then the lowest CIK (the older registrant). Checked against the
  SEC's official tickers (from the earlier design's EDGAR submissions data), this picks the right company in 56 of
  68 contested tickers; the 79 losing companies are counted with examples.
- **Exchange:** the Stooq folder of the ticker's price file (`nasdaq stocks` → `Nasdaq`, `nyse stocks` → `NYSE`,
  `nysemkt stocks` → `NYSE MKT`; `[sources.stooq].exchange_by_dir`).
- **Coverage vs. the submissions design:** 3,407 companies (13,394 filings) instead of 4,394 (16,933). The
  2,541 companies whose prefixes match no Stooq ticker break down by pattern in the counts file: 1,006 ticker-like
  prefixes that are not Stooq tickers (OTC/pink-sheet names Stooq does not carry, companies without listed common
  stock, or a prefix that is not the ticker), 842 prefixes with digits (CIK- or filing-agent-generated names such as
  `ck0001448038-...`, `ea0299462-...`), 503 generic names (`form10-k_htm.xml`), 190 prefixes longer than 5 letters
  (name abbreviations such as `chnbrdg`).
- **Stooq duplicates:** one close per `(ticker, trade_date)`; if two raw files normalize to the same ticker,
  the row from the alphabetically first `source_file` is used. Closes ≤ 0 are ignored.
- **Reaction date (event date):** `filed` is only a date, and about two thirds of 10-K/10-Q filings are accepted
  by EDGAR at or after the 16:00 market close (8,945 of the 13,394 `filing_returns` rows; counts file:
  *Filing returns by acceptance time et*). Using `filed` would put "day 1" on a close that happened before the
  filing was public. So the event date is `reaction_date`, from `fsds_sub.accepted` (EDGAR's acceptance time,
  US Eastern wall-clock time; see Step 4):
  - accepted **before** `[gold].market_close_et` (16:00) → `reaction_date` = the acceptance date (pre-market and
    intraday filings: that day's close is the first one that can react);
  - accepted **at/after** 16:00 → `reaction_date` = the next calendar day (the next trading day's close is the first
    reaction; weekends/holidays are skipped by the trading-day index);
  - `accepted` NULL (none in scope) → `filed`.

  Examples: Apple's FY2025 10-K was accepted 2025-10-31 06:01 (pre-market) → reaction 2025-10-31; Microsoft's
  10-Q 2026-04-29 16:06 → reaction 2026-04-30; Brown-Forman's 10-K 2026-06-12 16:02 (a Friday) → reaction
  2026-06-13, first trading day Monday 2026-06-15. EDGAR dates a filing accepted after 17:30 on the next business
  day, so `reaction_date` can also be earlier than `filed` (76 filings) but never a different trading day.
- **Returns:** trading days are the dates in the ticker's Stooq file, numbered 1, 2, ... per ticker.
  `base_close` = last close **strictly before** `reaction_date` (`base_price_date`). Day 1 = first trading day on
  or after `reaction_date`; `ret_kd = close(day k) / base_close − 1` for k in `[gold].return_horizons` = 1, 5, 30.
  A return is NULL when the k-th trading day does not exist yet in the snapshot, when there is no close before
  `reaction_date`, when the base close is more than 7 calendar days before `reaction_date` or day 1 more than 7 days
  after (`max_price_gap_days`), or when the window itself has a gap: the calendar span from `base_price_date` to the
  day-k date exceeds `[gold].return_window_max_days` (7 days for `ret_1d`, 14 for `ret_5d`, 60 for `ret_30d`; normal
  windows with holidays span at most about 4, 9 and 46 days). Gaps inside the window come from illiquid stocks with
  days missing from Stooq or trading halts; the return would no longer be a k-trading-day return. Stooq prices are
  split-adjusted, so returns across a split are correct.
- **Growth:** `revenue_yoy_growth` and `net_income_yoy_growth` = (current − prior) / prior, **only when
  prior > 0** (a ratio against a zero or negative base has no meaningful sign or size). `net_income_yoy_change`
  is the absolute USD change and is defined whenever both values exist, so a shrinking loss counts as an
  improvement. `growth_bucket` uses the **sign of the change** of each measure:
  `both_up` (revenue and net income both increased), `both_down` (both decreased), `mixed` (one up, one down,
  or either unchanged), `insufficient_data` (any of the four values missing).
- **Valuation (Q2):** the company's latest 10-K in scope: latest fiscal `period`, then latest `filed`, then max
  `adsh` (so a late-filed older 10-K never replaces the current year's). `price` = first Stooq close on/after the
  10-K's `reaction_date` (within 7 days), i.e. the first close after the market could read the 10-K.
  `eps_diluted_as_filed` = `EarningsPerShareDiluted`, `qtrs = 4`. `diluted_shares_as_filed` =
  `WeightedAverageNumberOfDilutedSharesOutstanding` (`qtrs = 4`), falling back to `CommonStockSharesOutstanding`
  (`qtrs = 0` at `period`); `shares_source` says which. **Share-scale fix:** some filers tag the share count in
  millions (McDonald's 10-K: `716.4` diluted shares), which would make the market cap absurdly small. If
  `shares × eps` does not reproduce `net_income_annual` within 25% but `shares × 1,000` or `shares × 1,000,000`
  does, the count is rescaled and the factor is kept in `shares_scale_applied` (1 = unchanged;
  `[gold].shares_scale_tolerance`). Without EPS and net income no rescale is tried.
- **Split correction (Q2):** Stooq prices are split-adjusted as of the snapshot (2026-12-10); the 10-K's EPS and share
  count are as filed. A split after the 10-K therefore makes P/E and market cap wrong by the split ratio (a 4:1 split:
  P/E 4× too low). A split makes later filings restate share counts retroactively, so the check compares **the same
  fact in two filings**:
  1. `split_check_method = 'restated_fact'`: a share-count fact (`CommonStockSharesOutstanding` or the
     weighted-average diluted count, same `ddate` and `qtrs`; usually shares outstanding at the 10-K's fiscal
     year-end, which every later 10-Q repeats as the balance-sheet comparative) in the 10-K and in the company's
     latest later in-scope filing that repeats one. `split_share_ratio` = later value / 10-K value. A diluted EPS
     fact re-reported later counts too, with the inverse ratio (`|EPS| ≥ 0.05`, so cent rounding can't fake a
     ratio); share counts are preferred. Issuance and buybacks don't change an already-reported number, so the ratio
     is exactly 1 unless there was a split.
  2. `split_check_method = 'share_count_change'` (fallback, no common fact): the latest later filing's current share
     count / the 10-K's. Issuance, mergers and buybacks move this ratio too: where both tests could be run, 148 of 195
     fallback matches (76%) were not splits (e.g. PNFP after its Synovus merger and SM Energy after Civitas both
     ~2×). So a fallback match is only flagged (`split_unconfirmed = true`), not applied, unless
     `[gold].split_fallback_restate = true`.
  3. `'none'`: no later in-scope filing with a share count (e.g. the 10-K is the company's last in-scope filing).

  If `split_share_ratio` is within ±5% (`split_tolerance`) of k or 1/k for k in `[gold].split_factors`
  (1.5, 2, 3, 4, 5, 6, 8, 10, 15, 20, 25, 30, 40, 50, 100), `split_factor` = that k (or 1/k for a reverse split),
  `split_suspected = true`, and `eps_diluted = eps_diluted_as_filed / split_factor`,
  `diluted_shares = diluted_shares_as_filed × split_factor` before any ratio. Otherwise `split_factor = 1`.
  Examples: Piper Sandler (PIPR, 4.000), Powell Industries (POWL, 3.000), Mueller Industries (MLI, 2.000) and Climb
  Global (CLMB, 4.000) move from P/E 4.9 / 6.4 / 8.7 / 5.1 to 19.8 / 19.2 / 17.4 / 20.4; Honeywell (EPS re-reported
  ×2, a 1-for-2 reverse split) gets P/E 17.0. Most detected splits are small-cap reverse splits. **Not corrected:** a
  split after the company's last in-scope filing (no filing reflects it; e.g. Booking Holdings, priced $159 against
  $165.57 EPS), and Stooq's adjustments for dividends and spin-offs (e.g. SITE Centers priced ~$0.75 after its
  liquidating distributions). Both produce absurdly low P/Es and are caught by the `pe_min` flag below.
- **Shares outstanding for market cap (companyfacts):** the filing's cover-page count,
  `dei:EntityCommonStockSharesOutstanding` (unit `shares`) from `companyfacts_facts` with `accn` = the filing's `adsh`
  (and the same CIK). If the filing reports it for several dates, the latest `period_end` wins; if two different
  values share that date the fact is treated as missing (0 cases). The same EPS × shares ≈ net income check as for
  FSDS catches cover pages tagged 1,000× too large or small (PKG reported 89,213,394,000 shares; 5 filings rescaled,
  `cover_shares_scale_applied`). Multi-class companies often have none: companyfacts holds no dimensional facts, so a
  per-class cover-page count (Brown-Forman's A and B shares) does not appear. Fallback: the FSDS share count of the
  same filing (diluted weighted average, else period-end outstanding, scale-fixed). `shares_source` =
  `companyfacts_cover`, `fsds_diluted_weighted_avg` or `fsds_shares_outstanding` (NULL if neither exists).
  Coverage: 11,507 of 13,394 filings and 2,861 of 3,322 companies use the cover page. Where both exist, the cover
  count is within 10% of the FSDS diluted weighted average for 2,179 of 2,679 companies; most of the rest are small
  caps that issued many shares after year-end (BitMine 15.7×) or did a reverse split.
- **Split coherence for shares:** the split factor detected for a company's latest 10-K applies to whichever count is
  used (`shares_outstanding = shares_outstanding_as_filed × split_factor`), since both the cover page and the FSDS
  count predate the split. In `filing_returns`, every filing filed on/before that 10-K gets the same factor
  (`shares_split_factor`); filings after it are left as filed (a split between them and the snapshot is not detected).
- **Market cap at filing and size bucket (Q1):** `market_cap_at_filing = base_close × shares_outstanding` (the last
  close before the reaction date, i.e. the market's value just before the filing). `size_bucket` = `small` (< $2B),
  `mid` ($2–10B), `large` (≥ $10B) from `[gold].size_small_max` / `size_large_min`, `unknown` without shares or a
  base close. Distribution in `filing_returns`: small 6,933, mid 3,298, large 2,691, unknown 472; of the 9,352
  filings usable for Q1: 4,359 / 2,531 / 2,200 / 262.
- **Ratios:** `market_cap = price × shares_outstanding`, `pe_ratio = price / eps_diluted` only if EPS > 0
  (`pe_meaningful = eps_diluted > 0`), `ps_ratio = market_cap / revenue_annual` only if revenue > 0.
  Absurd ratios are **kept and flagged**, not dropped: `pe_extreme` = P/E < 1 or > 1,000, `ps_extreme` = P/S > 100 or
  < 0.01 (`[gold].pe_min/pe_max/ps_max/ps_min`). A P/E below 1 (price below one year's earnings) almost always means a
  price/EPS mismatch (an uncorrected split or distribution adjustment, or mis-scaled EPS); above 1,000, near-zero EPS
  or mis-scaled XBRL. Step 7's Athena views filter on these flags.
- **Industry:** `sic` = `fsds_sub.sic` (4-digit, as filed). `sic_major_group` = the 2-digit major group `floor(sic / 100)` with its SIC-manual name, e.g. `36 Electronic & Other Electrical Equipment`, `73 Business Services` (all 83 groups in `[industry.sic_major_groups]`). `sic_division` from the major group (`[industry].sic_divisions`):

  | Major group | `sic_division` |
  |---|---|
  | 01–09 | Agriculture, Forestry & Fishing |
  | 10–14 | Mining |
  | 15–17 | Construction |
  | 20–39 | Manufacturing |
  | 40–49 | Transportation, Communications & Utilities |
  | 50–51 | Wholesale Trade |
  | 52–59 | Retail Trade |
  | 60–67 | Finance, Insurance & Real Estate |
  | 70–89 | Services |
  | 91–97 | Public Administration |
  | 99 | Nonclassifiable |

  This replaces the EDGAR submissions API's `sicDescription` of the earlier design.

## Gold tables

### `gold.filing_returns` (Q1)

**One row = one original 10-K or 10-Q filing (one `adsh`) in the four FSDS quarters by a company that maps to
a Stooq-priced ticker**, with that filing's year-over-year revenue/net-income change and the stock's return
over the 1, 5 and 30 trading days after the filing. Filings whose financials or prices are missing are kept
(with NULLs and `growth_bucket = 'insufficient_data'`) so the table's coverage is visible; Q1 analysis filters
on non-NULL returns and `growth_bucket <> 'insufficient_data'`.

| Column | Type | Meaning |
|---|---|---|
| `adsh` | string | Accession number of the filing (unique key) |
| `cik` | string | 10-digit CIK of the filer |
| `company_name` | string | companyfacts `entityName` (FSDS name if missing) |
| `ticker` | string | Primary ticker (normalized, Stooq-matched) |
| `exchange` | string | Listing exchange from the Stooq folder (`Nasdaq`, `NYSE`, `NYSE MKT`) |
| `ticker_match` | string | How the company's ticker was matched: `exact` or `squashed` (Stooq ticker without `-`) |
| `instance_ticker` | string | This filing's own instance-file prefix (may differ from `ticker`, see Selection rules) |
| `sic`, `sic_major_group`, `sic_division` | int, string, string | `fsds_sub.sic`, its 2-digit major group with name, SIC division (table above) |
| `form` | string | `10-K` or `10-Q` |
| `fy`, `fp` | int, string | Fiscal year and fiscal period (`FY`, `Q1`–`Q3`) as reported in FSDS |
| `period` | date | Balance-sheet date (month-end rounded) = end of the reported period |
| `filed` | date | Filing date EDGAR assigned |
| `accepted` | timestamp (no zone) | EDGAR acceptance time, US Eastern wall-clock (`fsds_sub.accepted`) |
| `accepted_after_close` | boolean | `accepted` at/after the 16:00 ET close (`[gold].market_close_et`) |
| `reaction_date` | date | Event date for prices: acceptance date, or the next calendar day if accepted after the close (`filed` if `accepted` is NULL) |
| `revenue_tag` | string | Which revenue tag was used |
| `revenue_current`, `revenue_prior_year` | double (USD) | Revenue for the period and the same period a year earlier |
| `revenue_yoy_growth` | double | (current − prior) / prior; NULL unless prior > 0 |
| `net_income_current`, `net_income_prior_year` | double (USD) | `NetIncomeLoss` for the period and a year earlier |
| `net_income_yoy_change` | double (USD) | current − prior (defined for negative bases too) |
| `net_income_yoy_growth` | double | (current − prior) / prior; NULL unless prior > 0 |
| `growth_bucket` | string | `both_up`, `both_down`, `mixed`, `insufficient_data` |
| `base_price_date`, `base_close` | date, double | Last trading day strictly before `reaction_date` and its close |
| `ret_1d`, `ret_5d`, `ret_30d` | double | Close on the 1st / 5th / 30th trading day on/after `reaction_date` ÷ `base_close` − 1 (NULL if the window spans more than 7 / 14 / 60 calendar days) |
| `cover_shares`, `cover_shares_scale_applied` | double, double | Cover-page shares outstanding for this accession from companyfacts (as reported), and the scale fix (1 = none) |
| `shares_source` | string | `companyfacts_cover`, `fsds_diluted_weighted_avg`, `fsds_shares_outstanding`, or NULL |
| `shares_split_factor` | double | Split factor of the company's latest 10-K if this filing was filed on/before it, else 1 |
| `shares_outstanding` | double | Shares used for the market cap: (cover × scale, else FSDS count) × `shares_split_factor` |
| `market_cap_at_filing` | double (USD) | `base_close × shares_outstanding` |
| `size_bucket` | string | `small` (< $2B), `mid` ($2–10B), `large` (≥ $10B), `unknown` |

### `gold.company_valuation` (Q2)

**One row = one company (one `cik`) with a Stooq-priced ticker, valued as of its latest 10-K in the four FSDS
quarters**: the share price right after the market could react to that 10-K, the annual diluted EPS, revenue and
share count from that 10-K (restated for a split detected after it), and the resulting P/E and P/S. Companies with only 10-Qs in scope are not included (counted in
the join file). Ratios that can't be computed are NULL, never dropped rows.

| Column | Type | Meaning |
|---|---|---|
| `cik` | string | 10-digit CIK (unique key) |
| `name`, `ticker`, `exchange`, `ticker_match` | string | companyfacts name, derived ticker, Stooq exchange, how the ticker matched |
| `sic`, `sic_major_group`, `sic_division` | int, string, string | Industry (as above) |
| `adsh`, `fy`, `period`, `filed` | string, int, date, date | The 10-K used |
| `accepted`, `accepted_after_close`, `reaction_date` | timestamp (no zone), bool, date | As in `filing_returns`, for that 10-K |
| `price_date`, `price` | date, double | First Stooq trading day on/after `reaction_date` and its close |
| `eps_diluted` | double (USD per share) | Annual diluted EPS, restated for a detected split (`eps_diluted_as_filed / split_factor`) |
| `eps_diluted_as_filed` | double (USD per share) | Annual `EarningsPerShareDiluted` as reported in the 10-K |
| `revenue_annual`, `net_income_annual` | double (USD) | Annual revenue (tag rule above) and net income |
| `diluted_shares` | double | Share count after the scale fix and the split restatement (`diluted_shares_as_filed × split_factor`) |
| `diluted_shares_as_filed`, `shares_scale_applied` | double, double | FSDS share count from the 10-K (diluted weighted average, else outstanding) after the scale fix, and the scale factor (1, 1e3, 1e6) |
| `cover_shares`, `cover_shares_date`, `cover_shares_scale_applied` | double, date, double | Cover-page shares outstanding for the 10-K's accession (companyfacts), its date, scale fix |
| `shares_outstanding_as_filed`, `shares_source` | double, string | Shares for the market cap before the split restatement (cover × scale, else the FSDS count) and which source |
| `shares_outstanding` | double | `shares_outstanding_as_filed × split_factor` |
| `split_check_method` | string | `restated_fact`, `share_count_change` (fallback) or `none` (see Split correction) |
| `split_ref_adsh`, `split_ref_tag` | string, string | The later filing compared with, and (for `restated_fact`) the tag of the common fact |
| `split_share_ratio` | double | Later / 10-K share count (for an EPS fact: 10-K / later EPS) |
| `split_factor`, `split_suspected` | double, bool | Split factor applied (1 = none; k forward, 1/k reverse); `split_factor ≠ 1` |
| `split_unconfirmed` | bool | The fallback ratio matched a split factor but was not applied |
| `market_cap`, `size_bucket` | double (USD), string | `price × shares_outstanding`; small/mid/large/unknown as in `filing_returns` |
| `pe_ratio`, `pe_meaningful`, `pe_extreme` | double, bool, bool | `price / eps_diluted` (NULL if EPS ≤ 0); EPS > 0; P/E < 1 or > 1,000 |
| `ps_ratio`, `ps_extreme` | double, bool | `market_cap / revenue_annual` (NULL if revenue ≤ 0); P/S > 100 or < 0.01 |

Aggregations (median P/E by industry/exchange, return by growth bucket) are left to the Step 7 Athena views.

## Rows that fail to join

The job counts the rows on each side of every join that don't match, with 2–3 example keys each, in
[`step5_join_counts.md`](step5_join_counts.md) (same content plus examples as JSON in
[`step5_join_counts.json`](step5_join_counts.json), for the slides). The buckets and the hypothesis for each:

| Side | Bucket | Hypothesized reason |
|---|---|---|
| `fsds_sub` | in-scope filings whose CIK has no companyfacts document | The SEC's companyfacts has no document for the CIK (no XBRL facts): 1 filing, CIK 0001953940. |
| `companyfacts_companies` | documents with no in-scope 10-K/10-Q | Should be 0: companyfacts was subset to in-scope CIKs. |
| `fsds_sub` | filings with no instance-file prefix / ambiguous squashed matches | Empty `instance`; several Stooq tickers equal to the prefix without `-`. Both 0. |
| `companyfacts_companies` | companies whose instance prefixes match no Stooq ticker | Filers whose XBRL file is not named after a listed ticker (generic `form10-k`, CIK/agent-generated, name abbreviations) or without exchange-listed common stock (debt-only issuers, funds/LPs, OTC names Stooq lacks). Broken down by prefix pattern. |
| `companyfacts_companies` | companies whose derived ticker is claimed by another CIK | Shared prefixes (parent/subsidiary/operating partnership, successor registrants, coincidences); the CIK with the most filings naming the ticker keeps it. |
| `stooq_prices` | Stooq tickers with no company | Foreign private issuers (20-F/40-F, ADRs), funds/trusts/SPACs without 10-K/10-Q, preferred and second share lines (one ticker per company), and companies whose file prefix is not their ticker. |
| `fsds_sub` | filings whose company has no Stooq ticker | Consequence of the company-level buckets above. |
| `companyfacts_facts` | filings with no cover-page shares fact for their accn / conflicting values | Dual-class companies (per-class counts are dimensional, not in companyfacts), filers that omit it; FSDS count used instead. |
| `filing_returns` | cover-page share count rescaled / no share count at all | Cover page tagged 1,000× off (fixed); neither a cover-page nor a company-level FSDS count (size_bucket `unknown`). |
| `fsds_num` | conflicting duplicate facts | Same filing/tag/period with two values (two taxonomy versions or a later restatement). Excluded rather than guessed. |
| `filing_returns` | no close before the reaction date / stale prices | Listing began after the filing (IPO/uplisting/ticker change) or trading halt/gap > 7 days around the reaction date. |
| `filing_returns` | insufficient trading days for `ret_kd` | Reaction date too close to the end of the Stooq snapshot for k trading days, or the stock stopped trading. |
| `filing_returns` | return window too long for `ret_kd` | Illiquid stock with days missing from Stooq, or a halt, inside the window: base → day k spans more than 7 / 14 / 60 calendar days; that return is NULL. |
| `fsds_num` | missing current revenue / net income | Banks, insurers and REITs use other revenue tags (interest income, premiums) or none; some filers use `ProfitLoss`; value only reported with a dimension. Missing revenue is broken down by SIC division (Finance dominates). |
| `fsds_num` | missing prior-year revenue / net income | New registrants/IPOs/spin-offs without comparatives, fiscal-year changes, or a tag switch between years. |
| `company_valuation` | companies with no 10-K in scope | Only 10-Qs in the window (10-K filed outside it, late, or only as an amendment; new registrant). |
| `company_valuation` | share count rescaled | Source XBRL error: share count tagged in thousands/millions; detected with the EPS × shares ≈ net income check, fixed, factor kept. |
| `company_valuation` | split detected / possible split unconfirmed / no later filing to check | Split after the 10-K (Stooq split-adjusted, EPS as filed): see Split correction. |
| `company_valuation` | market cap from the FSDS share count | No cover-page fact for the 10-K's accession. |
| `company_valuation` | `pe_extreme` low (P/E < 1) / high (P/E > 1,000) | Low: uncorrected split or dividend/spin-off price adjustment, mis-scaled EPS. High: near-zero EPS, mis-scaled XBRL. |
| `company_valuation` | missing EPS / EPS ≤ 0 / missing shares / missing revenue / extreme ratios | See reasons in the counts file; the row is kept, the ratio is NULL or flagged. |

The counts file also has breakdowns of acceptance time (before the open / market hours / after the close),
`reaction_date` vs. `filed`, and `split_check_method` / `split_factor`, and the **filing funnel** (in-scope filings → companyfacts document → Stooq ticker → all returns
populated → usable for Q1) and the final row count of each gold table.

## How to run

Part of the normal pipeline: `docker compose up` runs `integrate` after `transform` completes
(`depends_on: service_completed_successfully`), with Floci healthy. It runs `gold.py` then `verify_gold.py` in
the same Spark image as `transform`. To rerun only this step against existing silver tables:

```
docker compose build integrate
docker compose run --rm --no-deps integrate
```

The job runs Spark with `local[4]` and a 1.5 GB driver heap (about 60 seconds, peak 2.4 GiB of container memory), so it fits next to the other
containers in an 8 GB Docker Desktop VM. Both tables are written with `createOrReplace` (old snapshots expired), so reruns replace rather than append
and give identical results for the same silver input.

## Known limitations

- **Scope changes don't purge Postgres.** `bootstrap` skips seed files already recorded in `meta.load_log`, so
  removing a quarter from `[scope].fsds_quarters` (or raising `price_start_date`) leaves the old rows in the source
  tables, and they flow into bronze, silver and gold. Narrowing the scope needs a fresh start
  (`docker compose down -v`). Widening it works: the new files load on the next run.
- **Splits after the last in-scope filing** cannot be detected from filings (see Split correction); they and Stooq's
  dividend/spin-off adjustments show up as `pe_extreme` (P/E < 1).
- **Fallback split matches are not applied** by default (`split_unconfirmed`); their P/E and P/S may still be off
  by the split ratio if one of them was a real split.
