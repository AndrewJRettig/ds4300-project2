# Step 6: Hand Trace of Three Records

This walkthrough follows three records from the source systems to a curated (gold) table, in prose, with the arithmetic redone by hand. The raw values at every hop are in the generated [step6_traces.md](step6_traces.md); every number below was checked against it, and the gold values were recomputed independently with a calculator (not with the pipeline's code).

The path is the same for all three. Both other datasets join to the SEC Financial Statement Data Sets (FSDS): companyfacts on the CIK (and, for the cover-page share count, on the accession number), Stooq on a ticker taken from FSDS's own `sub.instance` (the XBRL instance file name).

```
Postgres fsds.sub / fsds.num ─┐                      ┌─ silver.fsds_sub (+ instance_ticker) / fsds_num ─┐
Mongo edgar.companyfacts ─────┼─ extract_load ─► S3 ─┼─ silver.companyfacts_companies / _facts ─────────┼─ gold.filing_returns
Postgres prices.daily ────────┘   raw/<ds>/<date>/   └─ silver.stooq_prices ────────────────────────────┘  gold.company_valuation
```

### When does the market see a filing? The reaction date

`filed` is only a date, and most 10-K/10-Q filings reach EDGAR after the 16:00 (ET) close. Such a filing can't move
that day's closing price, so the pipeline uses EDGAR's acceptance time (`fsds_sub.accepted`, US Eastern wall-clock
time) to set a **reaction date**: the acceptance date if accepted before 16:00, otherwise the next calendar day. The
base close is the last close strictly before the reaction date, and day 1 is the first trading day on/after it. The
three traces cover both cases:

| Filing | `accepted` (ET) | Before/after the 16:00 close | `filed` | Reaction date | Base close | Day 1 |
|---|---|---|---|---|---|---|
| Apple 10-K | 2025-10-31 **06:01** | before (pre-market) | 2025-10-31 | 2025-10-31 | Thu 2025-10-30 | Fri 2025-10-31 |
| Microsoft 10-Q | 2026-04-29 **16:06** | after | 2026-04-29 | 2026-04-30 | Wed 2026-04-29 | Thu 2026-04-30 |
| Brown-Forman 10-K | 2026-06-12 **16:02** | after (a Friday) | 2026-06-12 | Sat 2026-06-13 | Fri 2026-06-12 | Mon 2026-06-15 |

### Where the ticker comes from

The pipeline no longer looks a ticker up in an SEC ticker list. Each FSDS filing names its XBRL instance file, and
filers conventionally start that name with their ticker. Step 4 takes the text before the first `-` or `_` and
uppercases it (`instance_ticker`); Step 5 matches it to Stooq's normalized tickers, first exactly, then after removing
the `-` from Stooq's class-share tickers. The company's ticker is the one from its most recent in-scope filing whose
prefix matches, and it applies to all its filings.

| Filing | `instance` | Prefix | Stooq | Match |
|---|---|---|---|---|
| Apple 10-K | `aapl-20250927_htm.xml` | `AAPL` | `AAPL.US` → `AAPL` | exact |
| Microsoft 10-Q | `msft-20260331_htm.xml` | `MSFT` | `MSFT.US` → `MSFT` | exact |
| Brown-Forman 10-K | `bfb-20260430_htm.xml` | `BFB` | `BF-B.US` → `BF-B` → without `-`: `BFB` | squashed |

### Where the share count comes from

Market cap needs shares outstanding. The companyfacts document holds every XBRL fact the company has filed, including
the cover-page count `dei:EntityCommonStockSharesOutstanding`. Each value carries the accession number (`accn`) of the
filing it came from, so the pipeline takes the value whose `accn` equals the filing's `adsh` (latest `end` date if
there are several). If there is none, it falls back to the FSDS share count (diluted weighted average, else shares
outstanding at period end).

---

## Trace 1: Apple's FY2025 10-K → `gold.company_valuation` (and `gold.filing_returns`)

**1. Source systems.**
- Postgres `fsds.sub` has the filing `0000320193-25-000079`, a 10-K for the period ending `20250930`, filed `20251031`, with `cik = '320193'` and `instance = 'aapl-20250927_htm.xml'`. Every value is still text, exactly as the SEC published it.
- `fsds.num` holds the facts for that filing. Revenue (`RevenueFromContractWithCustomerExcludingAssessedTax`, 4 quarters) is $416.161B for the period ending 2025-09-30 and $391.035B for 2024-09-30. Net income is $112.010B vs $93.736B, diluted EPS 7.46, and the diluted share count 15,004,697,000.
- Mongo has Apple's companyfacts document, `_id = '0000320193'` (JSON `cik = 320193`, a number), with 3 taxonomies (`dei`, `ffd`, `us-gaap`), 520 tags and 25,604 fact values. Under `facts.dei.EntityCommonStockSharesOutstanding.units.shares` it lists 71 values from all of Apple's filings since 2009; exactly one has `accn = '0000320193-25-000079'`: **14,776,353,000** shares as of `end = 2025-10-17` (the cover page's "as of" date, two weeks before filing).
- Postgres `prices.daily` has Apple's prices under the ticker `AAPL.US`.

**2. Bronze (S3).** `extract_load` copied all of these unchanged:
- `sub` and `num` rows to `raw/fsds_sub/2026-12-11/part-<run id>-00000.parquet` and `raw/fsds_num/...`, still as strings.
- The whole companyfacts document as one JSON line of 3,859,379 characters in `raw/edgar_companyfacts/2026-12-11/part-<run id>-00006.jsonl.gz` (75 documents per part).
- All 487 `AAPL.US` price rows.

The trace confirmed each bronze copy is identical to its source (the JSON line parses to exactly the Mongo document).

**3. Silver (cleaning).**
- **CIK:** `'320193'` (FSDS) and `320193` (companyfacts) both became `'0000320193'`, the key that joins the two SEC datasets.
- **Types:** `period` and `filed` became DATEs (2025-09-30, 2025-10-31), `accepted` (`'2025-10-31 06:01:00.0'`) a TIMESTAMP with its ET digits unchanged, `sic` the integer 3571, the fact values decimals.
- **Ticker:** `instance_ticker_raw = 'aapl'`, `instance_ticker = 'AAPL'`. Stooq's `AAPL.US` became `AAPL`.
- **companyfacts:** `silver.companyfacts_companies` has one row for Apple (`fact_count` 25,604, of which 2,345 were filed on/after 2025-01-01 and exploded into `companyfacts_facts`). The cover-page fact is one row there: `taxonomy = 'dei'`, `tag = 'EntityCommonStockSharesOutstanding'`, `unit = 'shares'`, `period_end = 2025-10-17`, `val = 14776353000.000000` (decimal), `accn = '0000320193-25-000079'`, `form = '10-K'`, `filed = 2025-10-31`.
- **Duplicates:** none of these rows are flagged.

**4. Gold (curated).** I recomputed each value by hand:

| Value | Calculation | Result |
|---|---|---|
| Ticker | prefix `AAPL` = Stooq `AAPL` (exact); exchange from Stooq's `nasdaq stocks` folder | **AAPL, Nasdaq** |
| Industry | SIC 3571 → major group 35 | **35 Industrial & Commercial Machinery & Computer Equipment**, Manufacturing |
| Revenue growth | 416,161 ÷ 391,035 − 1 | **6.43%** |
| Net income growth | 112,010 ÷ 93,736 − 1 | **19.50%**, so `growth_bucket = both_up` |
| Reaction date | accepted 06:01, before the 16:00 close | **2025-10-31** (same day) |
| Price used for valuation | first close on/after the reaction date: 2025-10-31 close | **$269.17** |
| Split check | the latest later filing (10-Q `0000320193-26-000020`) re-reports shares outstanding at the FY2025 year-end; ratio = 1.000 | **no split**, `split_factor = 1` |
| P/E | 269.17 ÷ 7.46 | **36.08** (between 1 and 1,000, so `pe_extreme = false`) |
| Shares for market cap | cover page (companyfacts) 14,776,353,000 × scale 1 × split 1 | **14,776,353,000**, `shares_source = companyfacts_cover` |
| Market cap | 269.17 × 14,776,353,000 | **$3.977T** → `size_bucket = large` (≥ $10B) |
| P/S | 3,977.35B ÷ 416.161B | **9.56** |
| 1-day return (filing_returns) | base = last close *before* the reaction date, 2025-10-30 = 270.197; 269.17 ÷ 270.197 − 1 | **−0.38%** |
| 5-day return | 2025-11-06 = 268.573; 268.573 ÷ 270.197 − 1 | **−0.60%** |
| 30-day return | 2025-12-12 = 277.314; 277.314 ÷ 270.197 − 1 | **+2.63%** |
| Market cap at filing (filing_returns) | base close 270.197 × 14,776,353,000 | **$3.993T** → `large` |

The cover-page count is 1.5% below the FSDS diluted weighted average (15,004,697,000) because Apple keeps buying back
stock: the cover page is a point-in-time count two weeks after year-end, the diluted figure an average over the year
plus dilutive securities. Using it moves P/S from 9.70 (first design) to 9.56; P/E is unchanged. All 59 recomputed
fields match (27 in `filing_returns`, 32 in `company_valuation`, including the independently derived ticker, the split
check, the share source, the market cap and the size bucket).

---

## Trace 2: Microsoft's FY2026 Q3 10-Q → `gold.filing_returns`

**1. Source systems.**
- `fsds.sub` has the filing `0001193125-26-191507`, a 10-Q for the quarter ending `20260331`, filed `20260429`, accepted `2026-04-29 16:06:00.0` (six minutes after the close), `cik = '789019'`, `instance = 'msft-20260331_htm.xml'`.
- The accession number starts with `0001193125`, the filing agent's CIK, not Microsoft's. So the company has to come from `sub.cik`, never from the accession number; the companyfacts value is matched on the CIK **and** `accn`.
- `fsds.num` has single-quarter (`qtrs = 1`) facts: revenue $82.886B for the quarter ending 2026-03-31 vs $70.066B a year earlier, and net income $31.778B vs $25.824B.
- Mongo has Microsoft's companyfacts document, `_id = '0000789019'` (4 taxonomies, 578 tags, 33,058 values). Of its 69 `EntityCommonStockSharesOutstanding` values, the one with this 10-Q's `accn` is **7,428,434,704** shares as of 2026-04-23.
- `prices.daily` has `MSFT.US`.

**2. Bronze.** Copied unchanged: the `num` rows in `raw/fsds_num/...`, the document as one 4,937,977-character JSON line in `raw/edgar_companyfacts/.../part-<run id>-00010.jsonl.gz`, the prices in `raw/stooq_prices/...`.

**3. Silver.**
- CIK `'789019'` became `'0000789019'` on both sides.
- The dates were typed; `instance_ticker = 'MSFT'`; `MSFT.US` became `MSFT`.
- The cover-page value is one `companyfacts_facts` row (`period_end` 2026-04-23, `val` 7428434704.000000, `fp = 'Q3'`).

**4. Gold.**
- **Ticker:** `MSFT` = Stooq `MSFT` (exact), Nasdaq. Industry: SIC 7372 → **73 Business Services**.
- **Matching the prior-year quarter:** the job picks the fact whose `ddate` is 12 months before the current period, within ±7 days, with the same `qtrs = 1`. That is 2025-03-31.
- **Growth:**
  - Revenue: 82,886 ÷ 70,066 − 1 = **18.30%**
  - Net income: 31,778 ÷ 25,824 − 1 = **23.06%**
  - So `growth_bucket = both_up`.
- **Reaction date:** accepted at 16:06, after the 16:00 close, so the reaction date is the next day, **2026-04-30**.
- **Base close:** the last close before 2026-04-30 is the filing day itself, 2026-04-29, at **$421.932**.
- **Returns:**
  - Day 1, 2026-04-30 (close $405.351): 405.351 ÷ 421.932 − 1 = **−3.93%**
  - Day 5, 2026-05-06 (close $411.494): **−2.47%**
  - Day 30, 2026-06-11 (close $388.856): **−7.84%**
- **Market cap at filing:** the split factor of Microsoft's latest in-scope 10-K (`0001193125-26-323660`, filed after this 10-Q) is 1, so the shares stay 7,428,434,704. 421.932 × 7,428,434,704 = **$3.134T** → **`size_bucket = large`**.

All 27 recomputed fields match (including `accepted_after_close = true`, `reaction_date`, the independently derived ticker, `shares_source = companyfacts_cover` and the size bucket). This record shows the Q1 question in miniature: strong growth on both measures, yet a large-cap stock that fell after the filing and over the following 30 trading days.

---

## Trace 3: Brown-Forman's FY2026 10-K, ticker `BF-B` (edge case) → `gold.company_valuation`

This record exercises the edge cases of both new joins.

**1. Source systems.**
- `fsds.sub` has the filing `0000014693-26-000024`, a 10-K for the period ending `20260430`, filed `20260612` (a Friday), accepted `2026-06-12 16:02:00.0`, two minutes after the close, `instance = 'bfb-20260430_htm.xml'`.
- Its CIK is `'14693'`, only 5 digits, so it needs five leading zeros restored to meet the companyfacts document `_id = '0000014693'`.
- Brown-Forman has two share classes. Stooq stores the class-B shares as `BF-B.US` (file `nyse stocks/1/bf-b.us.txt`) and the class-A shares as `BF-A.US`.
- The companyfacts document (5 taxonomies, 474 tags, 21,205 values) has **no** `dei:EntityCommonStockSharesOutstanding` at all: Brown-Forman reports its cover-page share count per class, which is a dimensional fact, and companyfacts contains only non-dimensional facts.

**2. Bronze.** Copied unchanged (the document is a 3,166,974-character line in part `00000`).

**3. Silver.**
- `'14693'` became `'0000014693'`. Without the padding it would never match the companyfacts `_id`.
- `instance_ticker_raw = 'bfb'`, `instance_ticker = 'BFB'`.
- Stooq's `BF-B.US` was normalized to `BF-B`. The `-B` class separator is kept, which is exactly why `BFB` doesn't match it directly.

**4. Gold.**
- **Ticker:** `BFB` is not a Stooq ticker. Removing the `-` from Stooq's tickers gives `BFB` for exactly one of them, `BF-B` (`BF-A` gives `BFA`), so the match is **`squashed`** and unambiguous: **`BF-B`**, on the **NYSE** (Stooq folder `nyse stocks`). The company's ticker comes from its latest matching filing (10-Q `0000014693-26-000052`), which also says `bfb`. The trace derives it again from the Postgres `fsds.sub` and `prices.daily` rows and gets the same answer. Only 4 companies need this rule (also `BRKA` → `BRK-A`, `CRDA` → `CRD-A`, `ANGPD` → `ANG-PD`).
- **Industry:** SIC 2080 → **20 Food & Kindred Products**, Manufacturing.
- **Reaction date:** accepted at 16:02 on Friday → Saturday 2026-06-13 → first trading day Monday **2026-06-15**.
- **Growth:**
  - Revenue: 3,928 ÷ 3,975 − 1 = **−1.18%**
  - Net income: 715 ÷ 869 − 1 = **−17.72%**
  - So `growth_bucket = both_down`.
- **Valuation price:** the first close on/after the reaction date, Monday 2026-06-15, at **$26.5061**.
- **P/E:** 26.5061 ÷ 1.53 = **17.32**
- **Returns (its `filing_returns` row):** base 2026-06-12 $26.5749; day 1 2026-06-15 $26.5061 → **−0.26%**; day 5 2026-06-22 $26.8209 → **+0.93%**; day 30 2026-07-28 $28.4345 → **+7.00%**.
- **Shares, market cap, P/S and size are NULL / `unknown`, deliberately.**
  - No cover-page count in companyfacts (dual-class, see above).
  - The FSDS fallback is empty too: no company-level `WeightedAverageNumberOfDilutedSharesOutstanding` or `CommonStockSharesOutstanding` (both are reported per class).
  - Without a share count there's no market cap, so `market_cap`, `ps_ratio` and `shares_source` are NULL and `size_bucket = 'unknown'`. The filing is counted under "no share count at all" / "missing share count" in [step5_join_counts.md](step5_join_counts.md), and the Q1 size query leaves `unknown` out.
- **Split check:** not possible (`split_check_method = 'none'`, no share count to compare), `split_factor = 1`.

All 59 recomputed fields match (27 in `filing_returns`, 32 in `company_valuation`), including the expected NULLs.

---

## What the three traces show together

| Check | Trace 1 (AAPL) | Trace 2 (MSFT) | Trace 3 (BF-B) |
|---|---|---|---|
| Bronze identical to source (incl. the whole companyfacts JSON line) | ✅ | ✅ | ✅ |
| CIK zero-padded to join FSDS to companyfacts | 320193 → 0000320193 | 789019 → 0000789019 | 14693 → 0000014693 |
| Ticker from the instance file name | `aapl-…` → AAPL (exact) | `msft-…` → MSFT (exact) | `bfb-…` → BFB → BF-B (squashed) |
| Stooq ticker normalized | AAPL.US → AAPL | MSFT.US → MSFT | BF-B.US → BF-B (class share) |
| companyfacts → cover-page shares (accn = adsh) | 14,776,353,000 | 7,428,434,704 | none (dual-class) |
| Text → typed (dates, ints, decimals) | ✅ | ✅ | ✅ |
| Reaction date | 2025-10-31 (pre-market, same day) | 2026-04-30 (after close) | 2026-06-13 → trades 06-15 (after close, Friday) |
| Market cap / size bucket | $3.977T / large | $3.134T at filing / large | NULL / unknown |
| Ticker derived independently = gold | ✅ | ✅ | ✅ |
| Gold recomputed by hand | 59/59 | 27/27 | 59/59 (incl. NULL market cap and P/S) |
