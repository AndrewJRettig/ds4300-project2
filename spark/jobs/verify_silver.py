"""Check the silver Iceberg tables against docs/step4_cleaning_counts.json and basic key rules.

Usage: spark-submit verify_silver.py   (exits non-zero if any check fails)
"""

from __future__ import annotations

import json
import sys

from pyspark.sql import functions as F

from common import APP, CONFIG, NAMESPACE, SILVER, spark_session

KEYS = {
    "fsds_sub": ["adsh"],
    "fsds_num": ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg"],
    "stooq_prices": ["ticker", "trade_date"],
    "companyfacts_companies": ["cik"],
    "companyfacts_facts": ["cik", "taxonomy", "tag", "unit", "accn", "period_start", "period_end"],
}


def main():
    spark = spark_session("verify_silver")
    counts = json.loads((APP / f"{SILVER['counts_file']}.json").read_text())["tables"]
    tables = {r.tableName for r in spark.sql(f"SHOW TABLES IN {NAMESPACE}").collect()}
    failures = []

    def check(ok: bool, msg: str):
        print(("PASS " if ok else "FAIL ") + msg)
        if not ok:
            failures.append(msg)

    for name, key in KEYS.items():
        check(name in tables, f"{NAMESPACE}.{name} exists")
        if name not in tables:
            continue
        df = spark.table(f"{NAMESPACE}.{name}")
        m = counts[name]
        n = df.count()
        check(n == m["rows_out"], f"{name}: {n:,} rows = rows_out in counts file")
        collapsed = m.get("collapsed_after_typing", 0)
        check(m["rows_in"] == m["rows_out"] + m["exact_duplicates_removed"] + collapsed,
              f"{name}: rows_in {m['rows_in']:,} = out {m['rows_out']:,} + exact raw dups {m['exact_duplicates_removed']:,}"
              f" + collapsed after typing {collapsed:,} (bookkeeping only; Step 6 recounts raw dups from bronze)")
        check(m.get("rows_after_typing") == m["rows_in"],
              f"{name}: typing/explode kept every row ({m['rows_in']:,} -> {m.get('rows_after_typing')})")
        check(m.get("rows_after_orphan_cleanup") == m["rows_out"], f"{name}: row count unchanged by orphan-file cleanup")
        flagged = df.filter("is_duplicate").count()
        check(flagged == m["key_duplicate_rows_flagged"], f"{name}: {flagged:,} flagged rows match counts file")
        groups = df.groupBy(*key).agg(F.count(F.lit(1)).alias("n"), F.max("dup_count").alias("d"))
        check(groups.filter("n != d").count() == 0, f"{name}: dup_count equals actual rows per natural key")
        if "cik" in df.columns:
            bad = df.filter(F.col("cik").isNull() | ~F.col("cik").rlike(r"^\d{10}$")).count()
            check(bad == 0, f"{name}: every cik is 10 digits ({bad} bad)")
        if "ticker" in df.columns:
            bad = df.filter(F.col("ticker").isNull() | (F.col("ticker") != F.upper(F.trim("ticker")))
                            | F.col("ticker").rlike(r"[./_]|\.US$")).count()
            check(bad == 0, f"{name}: every ticker normalized ({bad} bad)")

    legacy = sorted(set(SILVER.get("dropped_tables", [])) & tables)
    check(not legacy, f"legacy tables dropped from the catalog ({', '.join(legacy) or 'none left'})")
    if "fsds_sub" in tables:
        bad = spark.table(f"{NAMESPACE}.fsds_sub").filter(
            F.col("instance_ticker").isNotNull() & ((F.col("instance_ticker") != F.upper(F.trim("instance_ticker")))
                                                    | F.col("instance_ticker").rlike("[-_]"))).count()
        check(bad == 0, f"fsds_sub: every instance_ticker uppercase, trimmed, no separator ({bad} bad)")
    if "companyfacts_facts" in tables:
        cf = counts["companyfacts_facts"]
        check(cf["fact_values_in_documents"] == cf["filtered_out_before_explode"] + cf["rows_in"],
              f"companyfacts_facts: values in documents {cf['fact_values_in_documents']:,} = filtered "
              f"{cf['filtered_out_before_explode']:,} + exploded {cf['rows_in']:,}")
        early = spark.table(f"{NAMESPACE}.companyfacts_facts").filter(
            F.col("filed") < F.lit(CONFIG["silver"]["companyfacts"]["min_filed"]).cast("date")).count()
        check(early == 0, f"companyfacts_facts: no value filed before the cutoff ({early})")
    if {"fsds_sub", "stooq_prices"} <= tables:
        for t, adsh in [("AAPL", "0000320193-25-000079"), ("BF-B", "0000014693-26-000024")]:
            s = spark.table(f"{NAMESPACE}.stooq_prices").filter(F.col("ticker") == t).count()
            it = [r.instance_ticker for r in spark.table(f"{NAMESPACE}.fsds_sub").filter(F.col("adsh") == adsh)
                  .select("instance_ticker").collect()]
            print(f"INFO {t}: {s:,} stooq price rows; instance_ticker of {adsh}: {it}")
    spark.stop()
    if failures:
        sys.exit(f"{len(failures)} check(s) failed")
    print("All silver checks passed")


if __name__ == "__main__":
    main()
