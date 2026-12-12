# Step 6: Hand Trace of Three Records

This follows three records from the source systems to gold, with the arithmetic redone by hand. The raw values at every hop are in the generated [step6_traces.md](step6_traces.md), and every number below was checked against it.

All three take the same path: Postgres and Mongo, then `extract_load` to S3 `raw/<dataset>/<date>/`, then the silver tables, then `gold.filing_returns` and `gold.company_valuation`. Three rules from Step 5 matter for reading them:

- The reaction date is the acceptance date if EDGAR accepted the filing before the 16:00 ET close, otherwise the next calendar day. The base close is the last close before it, and day 1 is the first trading day on or after it.
- The ticker is the instance file name's prefix, matched to Stooq exactly or after removing `-`.
- Shares outstanding come from the companyfacts value of `dei:EntityCommonStockSharesOutstanding` whose `accn` equals the filing's `adsh`, falling back to the FSDS share count.

| Filing | `accepted` (ET) | `instance` | Reaction date | Base close date | Day 1 |
|---|---|---|---|---|---|
| Apple 10-K | 2025-10-31 06:01 (pre-market) | `aapl-20250927_htm.xml`, `AAPL` exact | 2025-10-31 | Thu 2025-10-30 | Fri 2025-10-31 |
| Microsoft 10-Q | 2026-04-29 16:06 (after close) | `msft-20260331_htm.xml`, `MSFT` exact | 2026-04-30 | Wed 2026-04-29 | Thu 2026-04-30 |
| Brown-Forman 10-K | 2026-06-12 16:02 (after close, Friday) | `bfb-20260430_htm.xml`, `BFB` squashed to `BF-B` | Sat 2026-06-13 | Fri 2026-06-12 | Mon 2026-06-15 |

## Trace 1: Apple FY2025 10-K

**Source.** `fsds.sub` has filing `0000320193-25-000079`, a 10-K for the period ending `20250930`, filed `20251031`, with `cik = '320193'`, all as text. `fsds.num` has annual revenue (`RevenueFromContractWithCustomerExcludingAssessedTax`) of $416.161B vs $391.035B the year before, net income $112.010B vs $93.736B, diluted EPS 7.46 and a diluted share count of 15,004,697,000. Apple's Mongo document (`_id = '0000320193'`, JSON `cik` the number 320193) has 25,604 fact values. Of its 71 cover-page share values, exactly one has this `accn`: 14,776,353,000 shares as of 2025-10-17. Prices are under `AAPL.US`.

**Bronze.** The rows were copied unchanged as strings to Parquet, and the whole document is one 3,859,379-character JSON line in `raw/edgar_companyfacts/.../part-<run id>-00006.jsonl.gz`. The trace confirmed each copy is identical to its source.

**Silver.** Both CIKs became `'0000320193'`. `period` and `filed` became DATEs, `sic` the integer 3571, and the values decimals. `instance_ticker` is `AAPL`, and `AAPL.US` became `AAPL`. Of the document's 25,604 values, 2,345 were filed on or after 2025-01-01 and went into `companyfacts_facts`, including the cover-page row (`val = 14776353000.000000`). Nothing was flagged as a duplicate.

**Gold, recomputed by hand.**

| Value | Calculation | Result |
|---|---|---|
| Ticker, exchange | `AAPL` = Stooq `AAPL`, folder `nasdaq stocks` | AAPL, Nasdaq |
| Industry | SIC 3571, major group 35 | 35 Industrial & Commercial Machinery & Computer Equipment |
| Revenue growth | 416,161 / 391,035 - 1 | 6.43% |
| Net income growth | 112,010 / 93,736 - 1 | 19.50%, so `both_up` |
| Valuation price | close on 2025-10-31 | $269.17 |
| Split check | later 10-Q `0000320193-26-000020` re-reports the year-end share count; ratio 1.000 | no split |
| P/E | 269.17 / 7.46 | 36.08 |
| Market cap | 269.17 x 14,776,353,000 | $3.977T, large |
| P/S | 3,977.35B / 416.161B | 9.56 |
| 1-day return | base 2025-10-30 close 270.197; 269.17 / 270.197 - 1 | -0.38% |
| 5-day return | 2025-11-06 close 268.573 | -0.60% |
| 30-day return | 2025-12-12 close 277.314 | +2.63% |
| Market cap at filing | 270.197 x 14,776,353,000 | $3.993T, large |

The cover-page count is 1.5% below the FSDS diluted average because Apple keeps buying back stock, which moves P/S from 9.70 in the first design to 9.56. All 59 recomputed fields match.

## Trace 2: Microsoft FY2026 Q3 10-Q

**Source.** `fsds.sub` has filing `0001193125-26-191507`, a 10-Q for the quarter ending `20260331`, accepted `2026-04-29 16:06:00.0`, `cik = '789019'`. The accession number starts with `0001193125`, the filing agent's CIK, so the company has to come from `sub.cik` and the companyfacts value is matched on CIK and `accn` together. Single-quarter facts (`qtrs = 1`): revenue $82.886B vs $70.066B a year earlier, net income $31.778B vs $25.824B. The Mongo document has 69 cover-page values, and the one for this `accn` is 7,428,434,704 shares as of 2026-04-23.

**Bronze and silver.** Copied unchanged (the document is a 4,937,977-character line). In silver the CIK became `'0000789019'`, `instance_ticker` is `MSFT`, and `MSFT.US` became `MSFT`.

**Gold, recomputed by hand.** The prior-year quarter is the fact 12 months earlier (+/- 7 days) with the same `qtrs`, 2025-03-31. Industry is SIC 7372, major group 73 Business Services.

| Value | Calculation | Result |
|---|---|---|
| Revenue growth | 82,886 / 70,066 - 1 | 18.30% |
| Net income growth | 31,778 / 25,824 - 1 | 23.06%, so `both_up` |
| Base close | 2026-04-29 | $421.932 |
| 1-day return | 2026-04-30 close 405.351; 405.351 / 421.932 - 1 | -3.93% |
| 5-day return | 2026-05-06 close 411.494 | -2.47% |
| 30-day return | 2026-06-11 close 388.856 | -7.84% |
| Market cap at filing | 421.932 x 7,428,434,704 (split factor of the later 10-K is 1) | $3.134T, large |

All 27 recomputed fields match. Strong growth on both measures was still followed by a fall over 30 trading days for this large-cap stock.

## Trace 3: Brown-Forman FY2026 10-K (edge case)

**Source.** `fsds.sub` has filing `0000014693-26-000024`, a 10-K for the period ending `20260430`, accepted at 16:02 on Friday 2026-06-12, with `instance = 'bfb-20260430_htm.xml'` and the 5-digit CIK `'14693'`. Brown-Forman has two share classes, which Stooq stores as `BF-B.US` and `BF-A.US`. Its companyfacts document has no `dei:EntityCommonStockSharesOutstanding` at all, because the company reports its cover-page count per class, which is a dimensional fact, and companyfacts holds only non-dimensional facts.

**Bronze and silver.** Copied unchanged. `'14693'` became `'0000014693'`; without the padding it would never match the companyfacts `_id`. `instance_ticker` is `BFB`, and `BF-B.US` became `BF-B`, keeping the class separator, which is why `BFB` doesn't match directly.

**Gold, recomputed by hand.** `BFB` is not a Stooq ticker. Removing `-` from Stooq's tickers gives `BFB` for exactly one, `BF-B` (`BF-A` gives `BFA`), so the match is `squashed` and unambiguous, on the NYSE. Only 4 companies need this rule. Industry is SIC 2080, major group 20 Food & Kindred Products.

| Value | Calculation | Result |
|---|---|---|
| Revenue growth | 3,928 / 3,975 - 1 | -1.18% |
| Net income growth | 715 / 869 - 1 | -17.72%, so `both_down` |
| Valuation price | first close on/after Sat 2026-06-13, Mon 2026-06-15 | $26.5061 |
| P/E | 26.5061 / 1.53 | 17.32 |
| 1-day return | base 2026-06-12 close 26.5749; 26.5061 / 26.5749 - 1 | -0.26% |
| 5-day return | 2026-06-22 close 26.8209 | +0.93% |
| 30-day return | 2026-07-28 close 28.4345 | +7.00% |

Shares, market cap, P/S and size are NULL or `unknown` on purpose. There is no cover-page count in companyfacts, and the FSDS fallback is empty too because both share-count tags are reported per class. The filing is counted under "no share count at all" in [step5_join_counts.md](step5_join_counts.md), and the split check is `none` with `split_factor = 1`. All 59 recomputed fields match, including the expected NULLs.

## Summary

| Check | Apple | Microsoft | Brown-Forman |
|---|---|---|---|
| Bronze identical to source | yes | yes | yes |
| CIK padding | 320193 to 0000320193 | 789019 to 0000789019 | 14693 to 0000014693 |
| Ticker | `aapl` to AAPL (exact) | `msft` to MSFT (exact) | `bfb` to BF-B (squashed) |
| Cover-page shares | 14,776,353,000 | 7,428,434,704 | none (dual-class) |
| Market cap / size | $3.977T / large | $3.134T at filing / large | NULL / unknown |
| Gold recomputed | 59/59 | 27/27 | 59/59 |
