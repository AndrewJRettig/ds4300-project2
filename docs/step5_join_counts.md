# Step 5 Join Counts

Generated 2026-12-11T19:46:15+00:00 by `spark/jobs/gold.py` in 54.6 s. Every number here is computed by the job (rerun = refresh). Full detail with example keys: [step5_join_counts.json](step5_join_counts.json). Definitions: [step5_integration.md](step5_integration.md).

## Inputs

| Input | Value |
|---|---|
| fsds sub rows | 26,703 |
| in scope forms | ['10-K', '10-Q'] |
| companyfacts companies | 6,027 |
| cover shares facts for in scope filings | 18,738 |
| stooq distinct tickers | 9,506 |
| stooq last trade date | 2026-12-10 |

## Gold tables

| Table | Rows | One row per |
|---|---|---|
| `lake.gold.company_valuation` | 3,322 | `cik` |
| `lake.gold.filing_returns` | 13,394 | `adsh` |

## Filing funnel (fsds_sub -> gold.filing_returns)

| Step | Filings | Distinct CIKs |
|---|---|---|
| fsds_sub filings with form in ['10-K', '10-Q'] (amendments excluded) | 22,363 | 6,028 |
| ... whose CIK has a companyfacts document | 22,362 | 6,027 |
| ... whose company has a derived Stooq ticker (filing_returns grain) | 13,394 | 3,407 |
| ... in gold.filing_returns with every return horizon populated | 13,273 | 3,388 |
| ... and growth_bucket != insufficient_data (usable for Q1) | 9,352 | 2,479 |

## Rows that fail to join (each side) and hypothesized reason

| Side | Bucket | Count | Unit | Hypothesized reason | Examples |
|---|---|---|---|---|---|
| `fsds_sub` | in-scope filings whose CIK has no companyfacts document | 1 (1 distinct cik) | filings | The SEC's bulk companyfacts.zip has no document for this CIK: the company has no XBRL financial data in the API (listed in data/seed/edgar/companyfacts_missing_ciks.txt when the seed was built). Gold requires a companyfacts document (name, cover-page shares), so these filings are left out. | 0001953940, BLACKSTONE PRIVATE EQUITY STRATEGIES FUND (TE) L.P., 0001953940-26-000007, 10-Q |
| `companyfacts_companies` | documents with no in-scope 10-K/10-Q in fsds_sub | 0 | companies | companyfacts was subset to the CIKs with an in-scope 10-K/10-Q, so this should be 0. |  |
| `fsds_sub` | in-scope filings with no instance-file prefix | 0 | filings | fsds_sub.instance is empty or starts with a separator, so no ticker can be derived. |  |
| `fsds_sub` | ambiguous squashed matches (several Stooq tickers without '-' equal the prefix) | 0 | filings | The prefix equals several Stooq tickers once '-' is removed (e.g. 'ABCD' = 'AB-CD' and 'ABC-D'); the alphabetically first is used. |  |
| `companyfacts_companies` | companies whose instance prefixes match no Stooq ticker | 2,541 | companies | The instance file name does not start with a listed ticker: many filers (or their filing agents) name the XBRL file after the form, the CIK or an abbreviation; companies without exchange-listed common stock (debt-only issuers, funds/LPs, OTC names that Stooq does not carry) have no Stooq ticker at all. With the EDGAR submissions API this coverage was higher (it lists tickers); see the breakdown by pattern. | 0000001961, GEMAXEL INC, wdddq32025_htm.xml, prefix contains digits (CIK- or filing-agent-based file name); 0000008146, ASTRONOVA, INC., alot-20260430_htm.xml, ticker-like prefix not in Stooq (OTC/pink sheet, no listed common stock, delisted, or not the ticker); 0000008177, ATLANTIC AMERICAN CORP, ef20054956_10q_htm.xml, ticker-like prefix not in Stooq (OTC/pink sheet, no listed common stock, delisted, or not the ticker) |
| `companyfacts_companies` | companies whose derived ticker is claimed by another CIK (tie-break lost) | 79 | companies | Several filers use the same prefix: a parent and its subsidiary/operating partnership (LUMN: Lumen, Qwest, Level 3; QSR Inc. and LP), successor registrants (new CIK after a merger), or an unrelated filer whose name abbreviation is someone's ticker (ALL: Allstate and Alliance Laundry). The CIK with the most filings naming the ticker keeps it, then the lowest CIK. | AB, 0001109448, 0000825313, AB; ACI, 0002031750, 0001646972, ACI; ADC, 0001771910, 0000917251, ADC |
| `stooq_prices` | Stooq tickers with no company | 6,099 | tickers | No in-scope filer's instance prefix names this ticker: foreign private issuers (20-F/40-F, many ADRs), closed-end funds/trusts/SPACs without 10-K/10-Q, stocks delisted before the window, and companies whose instance file is not named after their ticker, plus preferred/second share lines (a company gets one ticker). | AAAA, NYSE, 2025-10-14, 2026-12-10, traded during the FSDS window; AAAC, NYSE, 2026-05-13, 2026-12-08, traded during the FSDS window; AAAD, NYSE, 2026-06-04, 2026-10-16, traded during the FSDS window |
| `fsds_sub` | filings (with a companyfacts document) whose company has no Stooq ticker | 8,968 (2,620 distinct cik) | filings | Company-level buckets above: no instance prefix matches Stooq, or the ticker went to another CIK. | 0000001961, GEMAXEL INC, 0000001961-26-000014, 10-Q, wddd10q125_htm.xml; 0000001961, GEMAXEL INC, 0000001961-26-000025, 10-Q, wdddq22025_htm.xml; 0000001961, GEMAXEL INC, 0000001961-26-000030, 10-Q, wdddq32025_htm.xml |
| `companyfacts_facts` | filings with no cover-page shares fact for their accn | 1,887 (567 distinct cik) | filings | No dei:EntityCommonStockSharesOutstanding (shares) value with accn = adsh in the company's companyfacts: dual-class companies report the cover-page count per class (dimensional facts are not in companyfacts), some filers omit it, and filers whose fact was later re-filed under another accession. The FSDS share count is used instead (shares_source). | 0001193125-25-253570, 0001675149, AA; 0001500217-26-000046, 0001500217, AAT; 0001559720-25-000030, 0001559720, ABNB |
| `companyfacts_facts` | conflicting cover-page share values excluded (same accn and date) | 0 | filings | Two different values for the same filing and date; treated as missing rather than picked. |  |
| `fsds_num` | conflicting duplicate facts excluded | 0 | facts (adsh, tag, ddate, qtrs) | Same filing/tag/period reported with different values (different taxonomy versions or a value restated in a later quarterly FSDS file). Not resolvable without the presentation file, so the fact is treated as missing rather than guessed. |  |
| `filing_returns` | no Stooq close before the reaction date | 38 | filings | Ticker's Stooq history starts on/after the filing (IPO, uplisting or ticker change during the window) or the filing predates the price start date 2025-01-01. | 0001104659-25-107277, SATS, 2025-11-06; 0001104659-25-110494, NLST, 2025-11-13; 0001104659-25-111319, CEPL, 2025-11-14 |
| `filing_returns` | stale prices around the reaction date (> 7 calendar days) | 10 | filings | Trading halt, suspension, or gaps in the Stooq file around the filing; returns would span a much longer window than intended, so they are left NULL. | 0001104659-26-059378, SBXE, 2026-05-13, 2026-05-04, 2026-05-21; 0001104659-26-062446, ALOV, 2026-05-16, 2026-04-29, 2026-05-20; 0001104659-26-094851, SBXE, 2026-08-13, 2026-08-04, 2026-08-14 |
| `filing_returns` | insufficient trading days for ret_1d | 0 | filings | Fewer than 1 trading days between the reaction date and the end of the Stooq snapshot (2026-12-10), or the stock stopped trading/was delisted. |  |
| `filing_returns` | insufficient trading days for ret_5d | 0 | filings | Fewer than 5 trading days between the reaction date and the end of the Stooq snapshot (2026-12-10), or the stock stopped trading/was delisted. |  |
| `filing_returns` | insufficient trading days for ret_30d | 12 | filings | Fewer than 30 trading days between the reaction date and the end of the Stooq snapshot (2026-12-10), or the stock stopped trading/was delisted. | 0000058492-26-000430, LEG, 2026-08-06; 0001102993-26-000084, LPSN, 2026-08-08; 0001104659-26-092047, RMAX, 2026-08-07 |
| `filing_returns` | return window too long for ret_1d (> 7 calendar days, ret_1d NULL) | 4 | filings | Trading halt or missing days inside the window: base_price_date to the day-1 close spans more than 7 calendar days ([gold].return_window_max_days), so it is not a 1-trading-day return. | 0001104659-26-036353, ALOV, 2026-03-24, 2026-04-02; 0001104659-26-061515, CAQ, 2026-05-11, 2026-05-20; 0001104659-26-091130, DIT, 2026-08-04, 2026-08-13 |
| `filing_returns` | return window too long for ret_5d (> 14 calendar days, ret_5d NULL) | 33 | filings | Trading halt or missing days inside the window: base_price_date to the day-5 close spans more than 14 calendar days ([gold].return_window_max_days), so it is not a 5-trading-day return. | 0000353184-25-000126, AIRT, 2025-11-12, 2025-11-28; 0001104659-25-108504, DIT, 2025-11-07, 2025-11-26; 0001104659-25-110529, EGHA, 2025-11-12, 2025-11-28 |
| `filing_returns` | return window too long for ret_30d (> 60 calendar days, ret_30d NULL) | 59 | filings | Trading halt or missing days inside the window: base_price_date to the day-30 close spans more than 60 calendar days ([gold].return_window_max_days), so it is not a 30-trading-day return. | 0000353184-25-000126, AIRT, 2025-11-12, 2026-01-27; 0000353184-26-000016, AIRT, 2026-02-13, 2026-04-15; 0000779544-26-000023, ARKR, 2026-05-12, 2026-07-14 |
| `fsds_num` | filings missing current-period revenue | 3,310 | filings | Banks, insurers and REITs report revenue under other tags (e.g. InterestAndDividendIncomeOperating, Premiums earned, net interest income) or not at all; some filers use ProfitLoss instead of NetIncomeLoss; foreign filers report in a non-USD currency (excluded); the value may only exist with a dimension (segments) or a different period length. | 0000004962-25-000222, AXP, 61 Non-depository Credit Institutions; 0000004962-26-000080, AXP, 61 Non-depository Credit Institutions; 0000004962-26-000192, AXP, 61 Non-depository Credit Institutions |
| `fsds_num` | filings missing prior-year revenue (current present) | 64 | filings | New registrants/IPOs/spin-offs without a comparative period, fiscal-year changes (period length differs), or the prior value was tagged with the other revenue tag. | 0000909832-26-000029, COST, RevenueFromContractWithCustomerExcludingAssessedTax; 0001104659-25-106279, VSTM, Revenues; 0001104659-25-111274, SMTK, Revenues |
| `fsds_num` | filings missing current-period net income | 832 | filings | Filers with noncontrolling interests or partnerships tag ProfitLoss / NetIncomeLossAvailableToCommonStockholders / per-unit income instead of NetIncomeLoss; foreign filers report in a non-USD currency (excluded); or the value only exists with a dimension. | 0000004904-25-000171, AEP, 49 Electric, Gas & Sanitary Services; 0000004904-26-000013, AEP, 49 Electric, Gas & Sanitary Services; 0000004904-26-000034, AEP, 49 Electric, Gas & Sanitary Services |
| `fsds_num` | filings missing prior-year net income (current present) | 124 | filings | New registrants without comparatives, or a fiscal-year change. | 0000909832-26-000029, COST; 0001005286-25-000148, LFCR; 0001005286-26-000020, LFCR |
| `company_valuation` | companies with a Stooq ticker but no 10-K in scope | 85 | companies | Only 10-Qs in the four FSDS quarters: fiscal-year end/10-K filed outside the window, the 10-K was filed late or only as an amendment, or the company newly registered. | 0000043920, GREIF, INC., GEF; 0000940942, HUB GROUP, INC., HUBG; 0001005286, LIFECORE BIOMEDICAL, INC., LFCR |
| `filing_returns` | no share count at all (size_bucket = unknown) | 439 (142 distinct cik) | filings | Neither a cover-page shares fact for the accn (companyfacts) nor a company-level FSDS share count (often dual-class companies, which tag both per class). | 0000008063-25-000086, ATRO; 0000008063-26-000021, ATRO; 0000008063-26-000025, ATRO |
| `filing_returns` | cover-page share count rescaled (x1000 / x1e6 reporting error) | 5 (4 distinct cik) | filings | Source XBRL error on the cover page: dei:EntityCommonStockSharesOutstanding reported 1,000x too large (or small); detected because cover shares x the filing's diluted EPS reproduce its net income only after rescaling (same rule as the FSDS share count). Rescaled; factor kept in cover_shares_scale_applied. | 0001104659-26-060333, ARMP, 36710.0, 1000.0; 0001193125-26-074129, PKG, 89213394000.0, 0.001; 0001193125-26-219829, BBOT, 80107104.0, 0.001 |
| `company_valuation` | no price on/near the 10-K reaction date | 7 | companies | No Stooq close within 7 calendar days on/after the reaction date (halt, late listing, or gap in the file). | 0001035354, ELOX, 2026-03-17; 0001094831, BGCG, 2026-03-02; 0001415404, SATS, 2026-03-02 |
| `company_valuation` | missing diluted EPS (pe_ratio NULL) | 316 | companies | No company-level annual EarningsPerShareDiluted: LPs/trusts report per-unit amounts, some filers report only basic EPS, or the value is dimensioned by share class. | 0000004457, UHAL, 75 Automotive Repair, Services & Parking; 0000008504, UAVS, 37 Transportation Equipment; 0000016875, CP, 40 Railroad Transportation |
| `company_valuation` | EPS <= 0 (pe_ratio NULL, pe_meaningful = false) | 1,150 | companies | Loss-making year: a P/E is not meaningful for negative or zero earnings. | 0000002969, APD, -1.77; 0000003545, ALCO, -19.29; 0000005981, AVD, -1.75 |
| `company_valuation` | missing share count (market_cap and ps_ratio NULL) | 118 | companies | No cover-page shares fact for the 10-K's accn in companyfacts, and neither the weighted-average diluted share count nor CommonStockSharesOutstanding tagged at company level in FSDS (dual-class companies report both per class). | 0000004457, UHAL; 0000008063, ATRO; 0000014693, BF-B |
| `company_valuation` | market cap from the FSDS share count (no cover-page shares fact) | 343 | companies | No companyfacts cover-page fact for this 10-K's accn; the diluted (or period-end) FSDS count is used. | 0000012208, BIO, fsds_diluted_weighted_avg; 0000021076, CLX, fsds_diluted_weighted_avg; 0000024545, TAP, fsds_diluted_weighted_avg |
| `company_valuation` | missing or non-positive annual revenue (ps_ratio NULL) | 844 | companies | Banks, insurers and REITs report revenue under other tags (e.g. InterestAndDividendIncomeOperating, Premiums earned, net interest income) or not at all; some filers use ProfitLoss instead of NetIncomeLoss; foreign filers report in a non-USD currency (excluded); the value may only exist with a dimension (segments) or a different period length. | 0000001750, AIR, 37 Transportation Equipment; 0000002186, BKTI, 36 Electronic & Other Electrical Equipment; 0000004962, AXP, 61 Non-depository Credit Institutions |
| `company_valuation` | split detected after the 10-K (EPS / split_factor, shares x split_factor) | 39 | companies | Stooq prices are split-adjusted to the snapshot date but the 10-K's EPS and share count are as filed. A later filing re-reports one of the 10-K's share-count facts (same tag and date) multiplied by a split ratio (within 5% of k or 1/k, k in ['1.5', '2', '3', '4', '5', '6', '8', '10', '15', '20', '25', '30', '40', '50', '100']), so EPS and shares are restated before P/E, P/S and market cap. Mostly reverse splits by small caps. | ADV, 0.04000507196171169, 0.04, 0001193125-26-088543, 0001193125-26-334564; AGL, 0.039999710653729675, 0.04, 0001628280-26-011655, 0001628280-26-053355; AMIX, 0.04753226828816801, 0.05, 0001437749-26-018573, 0001437749-26-027429 |
| `company_valuation` | possible split, unconfirmed (fallback share-count change, not applied) | 19 | companies | No share-count fact in common with a later filing, but the latest later filing's share count differs from the 10-K's by about a split ratio. Share issuance, mergers and buybacks move this ratio too (where both tests apply, 76% of these matches were not splits), so it is flagged in split_unconfirmed only; EPS and shares are not restated. | ALMS, 1.50171490820658, 0001847367-26-000006, 0001847367-26-000018; AMC, 1.5267847891410216, 0001411579-26-000016, 0001411579-26-000059; BZFD, 1.456032773886613, 0001828972-26-000030, 0001828972-26-000138 |
| `company_valuation` | no later filing to check for a split (split_factor = 1) | 181 | companies | The 10-K is the company's last in-scope filing (or later ones have no company-level share count), so a split after it cannot be detected. | 0000007623, ARTW, 2026-02-12; 0000008670, ADP, 2026-08-05; 0000008858, AVT, 2026-08-14 |
| `company_valuation` | pe_extreme flagged low (P/E < 1) | 15 | companies | Price below one year's EPS: usually a dividend/spin-off adjustment in Stooq's back-adjusted prices that the split check does not correct (e.g. a ~$0.83 price), an undetected split, or mis-scaled EPS. Kept and flagged so Athena views can exclude them. | 0001482541, BNCWW, 0.0271, 2.52, 0.010753968253968254; 0001425627, SOBR, 0.5181, 6.12, 0.08465686274509804; 0000921299, KYNB, 7.37, 45.37, 0.1624421423848358 |
| `company_valuation` | pe_extreme flagged high (P/E > 1000) | 13 | companies | Near-zero EPS, an undetected split, or mis-scaled XBRL. Kept and flagged so Athena views can exclude them. | 0001441683, APPN, 1227.0; 0001109262, BILI, 249499.99999999997; 0001301787, BXC, 3357.5 |
| `company_valuation` | ps_extreme flagged (P/S > 100 or < 0.01) | 99 | companies | Pre-revenue biotech/tech, an undetected split or price adjustment, or share counts reported in thousands. Kept and flagged. | 0000320017, LSTA, 4008.743270294118; 0000704440, FORM, 101.38332820633347; 0000744218, CLDX, 1320.1248164660194 |
| `company_valuation` | share count rescaled (tagged in thousands/millions) | 21 | companies | Source XBRL error: the share count was tagged in thousands or millions, detected because shares x EPS matched net income only after rescaling. Rescaled, and the factor kept in shares_scale_applied. | 0000063908, MCD, 716.4, 1000000.0; 0000730272, RGEN, 56561.0, 1000.0; 0001061983, CYTK, 120103.0, 1000.0 |

### Filings by instance ticker match

| ticker_match | count |
|---|---|
| exact | 13,288 |
| no Stooq match | 9,058 |
| squashed | 16 |

### Companies without ticker by instance pattern

| pattern | count |
|---|---|
| ticker-like prefix not in Stooq (OTC/pink sheet, no listed common stock, delisted, or not the ticker) | 1,006 |
| prefix contains digits (CIK- or filing-agent-based file name) | 842 |
| generic file name (form10-k, form10q, ...) | 503 |
| prefix longer than 5 letters (a name abbreviation, not a ticker) | 190 |

### Companies by ticker match

| ticker_match | count |
|---|---|
| exact | 3,403 |
| squashed | 4 |

### Companies by ticker match examples

| ticker_match | count |
|---|---|
| ANGPD -> ANG-PD (cik 0001039828) | 1 |
| BFB -> BF-B (cik 0000014693) | 1 |
| BRKA -> BRK-A (cik 0001067983) | 1 |
| CRDA -> CRD-A (cik 0000025475) | 1 |

### Companies by exchange

| exchange | count |
|---|---|
| Nasdaq | 1,903 |
| NYSE | 1,402 |
| NYSE MKT | 102 |

### Stooq tickers without company by status

| status | count |
|---|---|
| traded during the FSDS window | 6,099 |

### Filing returns instance prefix vs company ticker

| prefix | count |
|---|---|
| same as the company ticker | 13,050 |
| prefix of this filing matches no Stooq ticker (company ticker from another filing) | 335 |
| a different Stooq ticker (ticker change; the most recent matching filing wins) | 9 |

### Filings with cover shares by dates reported

| dates | count |
|---|---|
| one date | 11,506 |
| several dates (latest used) | 1 |

### Filing returns by acceptance time et

| acceptance_time_et | count |
|---|---|
| at/after the 16:00 close (reaction = next day) | 8,945 |
| during market hours (reaction = same day) | 2,283 |
| before the 09:30 open (reaction = same day) | 2,166 |

### Filing returns reaction date vs filed

| reaction_vs_filed | count |
|---|---|
| reaction_date after filed (accepted after the close) | 8,033 |
| reaction_date = filed | 5,285 |
| reaction_date before filed (EDGAR dated the filing a later business day, e.g. accepted after 17:30) | 76 |

### Filings missing revenue by sic division

| sic_division | count |
|---|---|
| Finance, Insurance & Real Estate | 1,400 |
| Manufacturing | 1,199 |
| (null) | 177 |
| Services | 172 |
| Transportation, Communications & Utilities | 143 |
| Mining | 109 |
| Retail Trade | 49 |
| Wholesale Trade | 31 |
| Construction | 22 |
| Agriculture, Forestry & Fishing | 8 |

### Filing returns by growth bucket

| growth_bucket | count |
|---|---|
| both_up | 4,462 |
| insufficient_data | 4,006 |
| mixed | 3,422 |
| both_down | 1,504 |

### Filing returns shares source

| shares_source | count |
|---|---|
| companyfacts_cover | 11,507 |
| fsds_diluted_weighted_avg | 1,406 |
| (none) | 439 |
| fsds_shares_outstanding | 42 |

### Filing returns size bucket

| size_bucket | count |
|---|---|
| small | 6,933 |
| mid | 3,298 |
| large | 2,691 |
| unknown | 472 |

### Filing returns usable for q1 by size bucket

| size_bucket | count |
|---|---|
| small | 4,359 |
| mid | 2,531 |
| large | 2,200 |
| unknown | 262 |

### Company valuation shares source

| shares_source | count |
|---|---|
| companyfacts_cover | 2,861 |
| fsds_diluted_weighted_avg | 336 |
| (none) | 118 |
| fsds_shares_outstanding | 7 |

### Company valuation size bucket

| size_bucket | count |
|---|---|
| small | 1,730 |
| mid | 803 |
| large | 666 |
| unknown | 123 |

### Company valuation cover vs fsds diluted shares

| cover-page shares (scale-fixed) vs FSDS diluted weighted average | count |
|---|---|
| within 10% | 2,179 |
| 10%-50% apart | 347 |
| more than 50% apart (share issuance after year-end, reverse splits, or a reporting error) | 153 |

### Company valuation split check method

| split_check_method | count |
|---|---|
| restated_fact | 2,169 |
| share_count_change | 682 |
| none | 471 |

### Company valuation split factor

| split_factor | count |
|---|---|
| 1.0 | 3,283 |
| 0.05 | 9 |
| 0.1 | 7 |
| 0.02 | 3 |
| 0.3333333333333333 | 3 |
| 0.04 | 2 |
| 0.125 | 2 |
| 0.2 | 2 |
| 1.5 | 2 |
| 4.0 | 2 |
| 0.01 | 1 |
| 0.025 | 1 |
| 0.03333333333333333 | 1 |
| 0.06666666666666667 | 1 |
| 0.5 | 1 |
| 2.0 | 1 |
| 3.0 | 1 |
