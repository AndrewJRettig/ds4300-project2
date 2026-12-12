# Step 1 Source Profile

Generated 2026-12-11 by `planning/profile_sources.py` (FSDS quarter `2026q3`).

## FSDS (2026q3)
- `sub.txt`: 6,516 rows
- `num.txt`: 3,905,397 rows; columns `adsh, tag, version, ddate, qtrs, uom, segments, coreg, value, footnote`
- Top forms: 10-Q 5,263, 6-K 370, 10-K 344, 20-F 97, S-1 66, S-1/A 62, 10-Q/A 55, S-4/A 46

Company-level rows (no `segments`/`coreg`) for tags the business questions need:

| Tag | Rows |
|---|---|
| `CommonStockSharesOutstanding` | 9,112 |
| `EarningsPerShareDiluted` | 18,943 |
| `EntityCommonStockSharesOutstanding` | 1 |
| `NetIncomeLoss` | 25,693 |
| `RevenueFromContractWithCustomerExcludingAssessedTax` | 9,085 |
| `Revenues` | 7,301 |
| `WeightedAverageNumberOfDilutedSharesOutstanding` | 17,075 |

## Stooq (`d_us_txt.zip`)
- 13,508 files total; 9,512 stock files (ETFs excluded)
- Header: `<TICKER>,<PER>,<DATE>,<TIME>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>,<OPENINT>`
- Latest AAPL row: `AAPL.US,D,20261210,000000,348.2,351.78,340.87,341.43,40174516,0`

## Ticker join (FSDS CIK -> SEC ticker -> Stooq)
- SEC ticker map: 10,338 tickers
- 10-K/10-Q filer CIKs in 2026q3: 5,483
- With an SEC ticker: 5,007 (91%)
- Ticker found in Stooq: 4,332 (87% of those with a ticker)
- Sample unmatched tickers: GLXZ, BUKS, ABCP, DXYN, RLBY, FREVS, IEHC, GAMG, MMTRS, NUVR
