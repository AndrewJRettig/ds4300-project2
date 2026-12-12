# Step 2 Baseline Counts

Generated 2026-12-12T15:07:35+00:00 by `bootstrap/load_sources.py`.

| Dataset | Source system | Object | Count |
|---|---|---|---|
| FSDS submissions | PostgreSQL | `fsds.sub` | 26,703 rows |
| FSDS numeric values | PostgreSQL | `fsds.num` | 15,038,040 rows |
| EDGAR companyfacts API | MongoDB | `edgar.companyfacts` | 6,027 documents |
| Stooq daily prices | PostgreSQL | `prices.daily` | 3,573,628 rows (9,506 tickers, 20250102–20261210) |

## By quarter

| Quarter | `fsds.sub` | `fsds.num` |
|---|---|---|
| 2025q4 | 6,304 | 3,832,977 |
| 2026q1 | 6,169 | 3,690,955 |
| 2026q2 | 7,714 | 3,608,711 |
| 2026q3 | 6,516 | 3,905,397 |

## Load verification (seed file rows vs. rows loaded)

File rows = every data line in the seed file(s). Rejected = malformed lines (Stooq lines without exactly 10 comma-separated fields); filtered = well-formed lines out of scope (Stooq rows dated before 2025-01-01). The check is file rows = loaded + rejected + filtered.

| Dataset | Seed file | File rows | Loaded rows | Rejected (malformed) | Filtered (out of scope) | Match |
|---|---|---|---|---|---|---|
| fsds.num | 2025q4/num.txt | 3,832,977 | 3,832,977 | 0 | 0 | yes |
| fsds.num | 2026q1/num.txt | 3,690,955 | 3,690,955 | 0 | 0 | yes |
| fsds.num | 2026q2/num.txt | 3,608,711 | 3,608,711 | 0 | 0 | yes |
| fsds.num | 2026q3/num.txt | 3,905,397 | 3,905,397 | 0 | 0 | yes |
| fsds.sub | 2025q4/sub.txt | 6,304 | 6,304 | 0 | 0 | yes |
| fsds.sub | 2026q1/sub.txt | 6,169 | 6,169 | 0 | 0 | yes |
| fsds.sub | 2026q2/sub.txt | 7,714 | 7,714 | 0 | 0 | yes |
| fsds.sub | 2026q3/sub.txt | 6,516 | 6,516 | 0 | 0 | yes |
| prices.daily | d_us_txt.zip | 20,850,301 | 3,573,628 | 0 | 17,276,673 | yes |
| edgar.companyfacts | companyfacts.zip (CIK*.json members) | 6,027 | 6,027 | 0 | 0 | yes |
