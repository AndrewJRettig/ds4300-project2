"""Check the gold Iceberg tables against docs/step5_join_counts.json and key/sanity rules.

Usage: spark-submit verify_gold.py   (exits non-zero if any check fails)
"""

from __future__ import annotations

import json
import sys

from pyspark.sql import functions as F

from common import APP, CATALOG, CONFIG, spark_session
from gold import size_bucket

GOLD = CONFIG["gold"]
NS = f"{CATALOG}.{GOLD['namespace']}"
FORMS = CONFIG["scope"]["forms"]
TABLES = {  # table -> (unique key, columns that must never be NULL)
    "filing_returns": ("adsh", ["adsh", "cik", "ticker", "exchange", "ticker_match", "form", "filed", "reaction_date",
                                "growth_bucket", "size_bucket", "shares_split_factor"]),
    "company_valuation": ("cik", ["cik", "ticker", "exchange", "adsh", "filed", "reaction_date", "split_factor",
                                  "size_bucket"]),
}


def main():
    spark = spark_session("verify_gold")
    counts = json.loads((APP / f"{GOLD['counts_file']}.json").read_text())["gold_tables"]
    existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN {NS}").collect()}
    failures = []

    def check(ok: bool, msg: str):
        print(("PASS " if ok else "FAIL ") + msg)
        if not ok:
            failures.append(msg)

    for name, (key, not_null) in TABLES.items():
        check(name in existing, f"{NS}.{name} exists")
        if name not in existing:
            continue
        t = spark.table(f"{NS}.{name}")
        r = t.agg(F.count(F.lit(1)).alias("n"), F.countDistinct(key).alias("k"),
                  *[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in not_null]).first()
        check(r["n"] == counts[name]["rows"], f"{name}: {r['n']:,} rows = counts file {counts[name]['rows']:,}")
        check(r["n"] > 0, f"{name}: not empty")
        check(r["n"] == r["k"], f"{name}: {key} unique ({r['k']:,} distinct)")
        for c in not_null:
            check((r[f"null_{c}"] or 0) == 0, f"{name}: no NULL {c}")

    if "filing_returns" in existing:
        fr = spark.table(f"{NS}.filing_returns")
        bad = fr.filter(~F.col("form").isin(FORMS) | ~F.col("growth_bucket").isin(
            "both_up", "both_down", "mixed", "insufficient_data")).count()
        check(bad == 0, "filing_returns: form and growth_bucket in allowed sets")
        # reaction_date = acceptance date (before the close) or the next calendar day (at/after the close).
        expected = F.when(F.col("accepted").isNull(), F.col("filed")).otherwise(
            F.date_add(F.to_date("accepted"), F.when(F.col("accepted_after_close"), 1).otherwise(0)))
        bad = fr.filter(~F.col("reaction_date").eqNullSafe(expected)
                        | (F.col("accepted").isNotNull() & ~F.col("accepted_after_close").eqNullSafe(
                            F.date_format("accepted", "HH:mm") >= GOLD["market_close_et"]))).count()
        check(bad == 0, f"filing_returns: reaction_date follows accepted and the {GOLD['market_close_et']} ET close")
        bad = fr.filter(F.col("base_price_date") >= F.col("reaction_date")).count()
        check(bad == 0, "filing_returns: base_price_date strictly before reaction_date")
        bad = fr.filter(F.col("base_price_date").isNull() & F.coalesce(*[F.col(f"ret_{h}d") for h in GOLD["return_horizons"]]).isNotNull()).count()
        check(bad == 0, "filing_returns: no return without a base close")
        bad = fr.filter(F.col("revenue_yoy_growth").isNotNull() & ~(F.col("revenue_prior_year") > 0)).count()
        check(bad == 0, "filing_returns: revenue_yoy_growth only defined when prior > 0")
        tol = lambda a, b: F.abs(a - b) > 1e-9 * F.greatest(F.abs(a), F.abs(b), F.lit(1.0))
        bad = fr.filter(~F.col("market_cap_at_filing").eqNullSafe(F.col("base_close") * F.col("shares_outstanding"))
                        | ~F.col("size_bucket").eqNullSafe(size_bucket(F.col("market_cap_at_filing")))
                        | (F.col("cover_shares").isNotNull() & tol(F.col("shares_outstanding"), F.col("cover_shares")
                                                                    * F.col("cover_shares_scale_applied")
                                                                    * F.col("shares_split_factor")))
                        | (F.col("cover_shares").isNotNull() != (F.col("shares_source") == "companyfacts_cover"))).count()
        check(bad == 0, "filing_returns: market_cap_at_filing = base_close x shares_outstanding; size_bucket from it; "
                        "cover-page shares used whenever present")
    if "company_valuation" in existing:
        cv = spark.table(f"{NS}.company_valuation")
        bad = cv.filter((F.col("pe_ratio").isNotNull() & ~(F.col("eps_diluted") > 0))
                        | (F.col("ps_ratio").isNotNull() & ~(F.col("revenue_annual") > 0))
                        | (F.col("price_date") < F.col("reaction_date"))).count()
        check(bad == 0, "company_valuation: ratios only for positive EPS/revenue; price on/after reaction_date")
        tol = lambda a, b: F.abs(a - b) > 1e-9 * F.greatest(F.abs(a), F.abs(b), F.lit(1.0))
        bad = cv.filter(tol(F.col("eps_diluted") * F.col("split_factor"), F.col("eps_diluted_as_filed"))
                        | tol(F.col("diluted_shares"), F.col("diluted_shares_as_filed") * F.col("split_factor"))
                        | (F.col("split_suspected") != (F.col("split_factor") != 1))).count()
        check(bad == 0, "company_valuation: eps/shares = as-filed restated by split_factor; split_suspected consistent")
        bad = cv.filter(tol(F.col("shares_outstanding"), F.col("shares_outstanding_as_filed") * F.col("split_factor"))
                        | ~F.col("market_cap").eqNullSafe(F.col("price") * F.col("shares_outstanding"))
                        | ~F.col("size_bucket").eqNullSafe(size_bucket(F.col("market_cap")))
                        | tol(F.col("shares_outstanding_as_filed"), F.coalesce(
                            F.col("cover_shares") * F.col("cover_shares_scale_applied"), F.col("diluted_shares_as_filed")))
                        | (F.col("shares_outstanding_as_filed").isNull() != (F.col("cover_shares").isNull()
                                                                            & F.col("diluted_shares_as_filed").isNull()))).count()
        check(bad == 0, "company_valuation: market_cap = price x shares_outstanding (cover-page shares, else FSDS, x "
                        "split_factor); size_bucket from market_cap")
        pe = F.col("pe_ratio")
        bad = cv.filter(~F.col("pe_extreme").eqNullSafe((pe < GOLD["pe_min"]) | (pe > GOLD["pe_max"]))).count()
        check(bad == 0, f"company_valuation: pe_extreme = P/E < {GOLD['pe_min']} or > {GOLD['pe_max']}")

    print(f"\n{len(failures)} check(s) failed" if failures else "\nAll gold checks passed")
    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
