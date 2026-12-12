# Step 3 Extract Counts

Generated 2026-12-12T15:12:28+00:00 by `extract_load/extract_load.py` from the latest manifest of each dataset (full copies in this folder; the originals are `_manifest.json` in each S3 prefix).

| Dataset | Source | Load date | Files | MB | Step 2 baseline | Source at extract | Extracted | = source | = baseline |
|---|---|---|---|---|---|---|---|---|---|
| `edgar_companyfacts` | mongo `edgar.companyfacts` | 2026-12-12 | 81 | 846.5 | 6,027 | 6,027 | 6,027 | yes | yes |
| `fsds_num` | postgres `fsds.num` | 2026-12-12 | 16 | 200.3 | 15,038,040 | 15,038,040 | 15,038,040 | yes | yes |
| `fsds_sub` | postgres `fsds.sub` | 2026-12-12 | 1 | 2.1 | 26,703 | 26,703 | 26,703 | yes | yes |
| `stooq_prices` | postgres `prices.daily` | 2026-12-12 | 4 | 117.2 | 3,573,628 | 3,573,628 | 3,573,628 | yes | yes |
