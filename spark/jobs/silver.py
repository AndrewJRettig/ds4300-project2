"""Step 4: bronze (S3 on Floci) -> silver Iceberg tables.

For each bronze dataset, read the files listed in the newest load's _manifest.json, drop exact duplicates of the
raw (untyped) rows, give every column an explicit type, normalize the join keys (CIK, ticker, names, zip codes),
flatten/explode the EDGAR companyfacts JSON into a company table plus a fact-value table (taxonomy -> tag -> unit ->
values[], filtered to [silver.companyfacts].min_filed and counted), derive a ticker candidate from fsds_sub.instance,
drop rows that only became identical after
typing (counted separately), flag natural-key duplicates, then write each table with createOrReplace (reruns
replace, never append). All counts go to docs/step4_cleaning_counts.*

Usage: spark-submit silver.py [fsds_sub fsds_num stooq_prices companyfacts]   (default: all; a partial run
       updates only those tables' entries in the counts file)
"""

from __future__ import annotations

import json
import re
import sys
import time
import unicodedata
from functools import reduce
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import (APP, CATALOG, CATALOG_TYPE, CONFIG, NAMESPACE, S3_ENDPOINT, SILVER, WAREHOUSE, bronze_files,
                    latest_bronze, spark_session)

RESULTS: dict = {"tables": {}, "checks": {}}

# ---------------------------------------------------------------- column helpers


def clean(c):
    """Trim; empty string -> NULL."""
    t = F.trim(c.cast("string"))
    return F.when(t == "", None).otherwise(t)


def typed(c, kind: str):
    s = clean(c)
    if kind == "str":
        return s
    if kind == "upper":
        return F.upper(s)
    if kind in ("int", "long", "double"):
        return s.cast(kind)
    if kind == "decimal":
        return s.cast(T.DecimalType(28, 4))
    if kind == "decimal38":  # companyfacts val: up to 20 integer digits (and 3 values beyond 64-bit), 6 decimals
        return s.cast(T.DecimalType(38, 6))
    if kind == "date8":  # YYYYMMDD
        return F.to_date(s, "yyyyMMdd")
    if kind == "date":  # YYYY-MM-DD
        return F.to_date(s, "yyyy-MM-dd")
    if kind == "ts":  # ISO-8601 or 'YYYY-MM-DD HH:MM:SS.f'
        return F.to_timestamp(s)
    if kind == "bool01":
        return F.when(s == "1", True).when(s == "0", False)
    raise ValueError(kind)


def apply_types(df: DataFrame, spec: list[tuple[str, str, str]]) -> tuple[DataFrame, dict]:
    """spec = [(output name, source column, kind)]. Returns typed df and, per non-string column,
    how many non-blank source values failed to parse (became NULL)."""
    checks = [(out, src, kind) for out, src, kind in spec if kind not in ("str", "upper")]
    failures = {}
    if checks:
        row = df.agg(*[
            F.sum(F.when(clean(F.col(src)).isNotNull() & typed(F.col(src), kind).isNull(), 1).otherwise(0)).alias(out)
            for out, src, kind in checks]).first()
        failures = {k: int(v or 0) for k, v in row.asDict().items()}
    keep = [F.col(RAW_HASH)] if RAW_HASH in df.columns else []
    return df.select(*[typed(F.col(src), kind).alias(out) for out, src, kind in spec], *keep), failures


def cik10(c):
    """CIK as a 10-digit zero-padded string (EDGAR's form). Non-numeric -> NULL."""
    t = F.trim(c.cast("string"))
    return F.when(t.rlike(r"^\d{1,10}$"), F.lpad(t.cast("long").cast("string"), 10, "0"))


PREFERRED_UNDERSCORE = r"^([A-Z0-9]+)_([A-Z]?)$"


def norm_ticker(c):
    """Upper, trim, strip Stooq's '.US' suffix, class-share separators '.' and '/' -> '-', and Stooq's
    preferred forms 'JPM_D' / 'DCOM_' -> EDGAR's 'JPM-PD' / 'DCOM-P'."""
    t = F.regexp_replace(F.upper(F.trim(c)), r"\.US$", "")
    t = F.regexp_replace(t, r"[./]", "-")
    t = F.regexp_replace(t, PREFERRED_UNDERSCORE, "$1-P$2")
    return F.when(t != "", t)


TICKER_CFG = CONFIG["silver"]["instance_ticker"]


def instance_ticker(instance):
    """Ticker candidate from the XBRL instance file name (fsds_sub.instance): (raw prefix = text before the first
    separator, as in the source; normalized = trimmed, uppercased, a trailing 8-digit date removed). 'aapl-20250927_htm.xml'
    -> ('aapl', 'AAPL'); 'bfb-20260430_htm.xml' -> 'BFB' (matched to Stooq's 'BF-B' in gold); 'main20260331_10q_htm.xml'
    -> 'MAIN'. Many filers name the file after something else ('form10-q_htm.xml', 'ck0001448038-...'): those
    simply find no Stooq ticker in gold."""
    seps = "".join(re.escape(c) for c in TICKER_CFG["separators"])
    raw = F.regexp_extract(F.trim(instance), f"^([^{seps}]*)", 1)
    raw = F.when(raw != "", raw)
    t = F.upper(raw)
    if TICKER_CFG["strip_trailing_date"]:
        t = F.regexp_replace(t, r"^([A-Z]+)[0-9]{8}$", "$1")
    return raw, F.when(t != "", t)


def _normalize_name(s):
    if s is None:
        return None
    s = "".join(ch for ch in unicodedata.normalize("NFKD", s) if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", s).strip().upper() or None


# Spark has no built-in unaccent; NFKD + dropping combining marks ('É' -> 'E', 'ñ' -> 'n').
normalize_name = F.udf(_normalize_name, T.StringType())


def collapse_upper(c):
    """name_normalized without the diacritics step, to count names that diacritic stripping changed."""
    return F.upper(F.trim(F.regexp_replace(c, r"\s+", " ")))


def us_zip_fix(zip_col, is_us):
    """US ZIPs that lost a leading zero (4 digits, or 4+4 ZIP+4) get it back."""
    needs = is_us & zip_col.rlike(r"^\d{4}(-\d{4})?$")
    return F.when(needs, F.concat(F.lit("0"), zip_col)).otherwise(zip_col), needs


def count_where(df: DataFrame, **conds) -> dict:
    row = df.agg(*[F.sum(F.when(cond, 1).otherwise(0)).alias(k) for k, cond in conds.items()]).first()
    return {k: int(v or 0) for k, v in row.asDict().items()}


# ---------------------------------------------------------------- dedupe + write


def asize(c):
    """Array length, 0 for a NULL array (Spark's size(NULL) is -1)."""
    return F.greatest(F.size(c), F.lit(0))


RAW_HASH = "_raw_hash"


def with_raw_hash(df: DataFrame, lineage: str | None) -> DataFrame:
    """Add a 64-bit hash of the RAW (untyped) values of every column except the lineage column. Positional and
    NULL-safe (NULL hashes as a sentinel, so (NULL, 'a') != ('a', NULL)). apply_types() carries it through typing,
    so dedupe() can tell rows that were identical in the source from rows that only became identical after typing."""
    cols = [c for c in df.columns if c != lineage]
    return df.withColumn(RAW_HASH, F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in cols]))


def dedupe(df: DataFrame, key: list[str], lineage: str | None = None):
    """Two-stage exact dedupe in one shuffle, then natural-key flags.
    Stage 1: rows identical in the source (same typed values and same raw-value hash) collapse to one, keeping the
             smallest lineage value. Rows that differ in any source character are never merged here.
    Stage 2: rows whose raw values differ but whose typed values are identical (e.g. beyond decimal(28,4) scale,
             blank vs NULL) collapse; `_raw_variants` = distinct raw rows behind each output row.
    Then flag rows that still share a natural key: dup_count = rows with that key."""
    cols = [c for c in df.columns if c != RAW_HASH]
    data = [c for c in cols if c != lineage]
    lin = [F.min(lineage).alias(lineage)] if lineage else []
    # One hash partitioning on the typed values serves both aggregations (no second full shuffle).
    stage1 = df.repartition(*data).groupBy(*data, RAW_HASH).agg(*lin, F.count(F.lit(1)).alias("_n"))
    stage2 = stage1.groupBy(*data).agg(*lin, F.count(F.lit(1)).alias("_raw_variants"))
    out = (stage2.select(*cols, "_raw_variants")
           .withColumn("dup_count", F.count(F.lit(1)).over(Window.partitionBy(*key)).cast("int"))
           .withColumn("is_duplicate", F.col("dup_count") > 1))
    return out.persist(StorageLevel.MEMORY_AND_DISK)


ORPHAN_MIN_AGE_MS = 60 * 60 * 1000  # only files older than 1 hour: never a file another write is still committing


def remove_orphan_files(spark: SparkSession, table: str) -> int:
    """Delete files under the table location that no snapshot references and that are older than 1 hour (e.g.
    left by an earlier run that died mid-write), so reruns don't accumulate storage. The SQL procedure refuses
    intervals under 24 h; the action API allows it. This job is the only writer of the silver tables, and the
    1-hour margin keeps files of any write still in flight."""
    jvm = spark.sparkContext._jvm
    tbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
              .deleteOrphanFiles(tbl).olderThan(int(time.time() * 1000) - ORPHAN_MIN_AGE_MS).execute())
    return jvm.org.apache.iceberg.relocated.com.google.common.collect.Iterables.size(result.orphanFileLocations())


def write_table(name: str, df: DataFrame, rows_in: int, key: list[str], required: list[str],
                lineage: str | None, extra: dict) -> DataFrame:
    """df = typed rows carrying RAW_HASH (see with_raw_hash)."""
    t0 = time.monotonic()
    rows_typed = df.count()  # independent of rows_in (bronze count / sum of array sizes): nothing lost in typing/explode
    out = dedupe(df, key, lineage)
    stats = out.agg(
        F.count(F.lit(1)).alias("rows_out"),
        F.sum("_raw_variants").alias("raw_distinct"),
        F.sum(F.when(F.col("is_duplicate"), 1).otherwise(0)).alias("key_dup_rows"),
        F.sum(F.when(reduce(lambda a, b: a | b, [F.col(c).isNull() for c in required]), 1).otherwise(0)).alias("null_key_rows"),
    ).first()
    key_dup_keys = out.filter("is_duplicate").select(*key).distinct().count()
    rows_out = stats["rows_out"]
    rows_raw_distinct = int(stats["raw_distinct"] or 0)
    exact_removed = rows_typed - rows_raw_distinct  # stage 1: identical raw source rows
    collapsed = rows_raw_distinct - rows_out        # stage 2: raw rows differ, typed rows identical

    table = f"{NAMESPACE}.{name}"
    files = max(1, min(16, rows_out // 1_000_000))  # ~1M rows per data file; tiny tables get one file
    (out.drop("_raw_variants").coalesce(files).writeTo(table).using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.metadata.delete-after-commit.enabled", "true")
        .tableProperty("write.metadata.previous-versions-max", "5")
        .createOrReplace())
    written = out.sparkSession.table(table).count()
    if written != rows_out:
        raise RuntimeError(f"{table}: wrote {written:,} rows, expected {rows_out:,}")
    # createOrReplace keeps the old snapshots; expire them so reruns don't pile up files in MinIO.
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    ident = f"{SILVER['namespace']}.{name}"
    out.sparkSession.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{ident}', "
                         f"older_than => TIMESTAMP '{now}', retain_last => 1)")
    orphans = remove_orphan_files(out.sparkSession, table)
    after_cleanup = out.sparkSession.table(table).count()  # the cleanup must not have touched live data files
    if after_cleanup != rows_out:
        raise RuntimeError(f"{table}: {after_cleanup:,} rows after orphan-file cleanup, expected {rows_out:,}")

    RESULTS["tables"][name] = {
        "iceberg_table": table,
        "rows_in": rows_in,
        "exact_duplicates_removed": exact_removed,
        "collapsed_after_typing": collapsed,
        "rows_out": rows_out,
        "rows_after_raw_dedupe": rows_raw_distinct,
        "rows_after_typing": rows_typed,
        "rows_after_orphan_cleanup": after_cleanup,
        "reconciles": rows_in == rows_typed == rows_out + exact_removed + collapsed,
        "natural_key": key,
        "key_duplicate_rows_flagged": int(stats["key_dup_rows"] or 0),
        "key_duplicate_keys": key_dup_keys,
        "null_required_key_rows": int(stats["null_key_rows"] or 0),
        "orphan_files_removed": orphans,
        **extra,
        "seconds": round(time.monotonic() - t0, 1),
    }
    print(f"  {table}: {rows_in:,} in, {exact_removed:,} exact raw dups removed, {collapsed:,} collapsed after typing, "
          f"{rows_out:,} out, "
          f"{int(stats['key_dup_rows'] or 0):,} rows flagged as key duplicates")
    return out


def read_bronze_parquet(spark: SparkSession, dataset: str, columns: list[str]) -> tuple[DataFrame, int, dict]:
    prefix, manifest = latest_bronze(spark, dataset)
    schema = T.StructType([T.StructField(c, T.StringType()) for c in columns])
    df = spark.read.schema(schema).parquet(*bronze_files(prefix, manifest))  # only the files the manifest lists
    n = df.count()
    if n != manifest["total_rows"]:
        raise RuntimeError(f"{dataset}: read {n:,} rows, manifest says {manifest['total_rows']:,}")
    print(f"{dataset}: {n:,} rows from {prefix}")
    return df, n, {"bronze_prefix": prefix, "bronze_load_date": manifest["load_date"], "manifest_rows": manifest["total_rows"]}


# ---------------------------------------------------------------- FSDS


SUB_COLS = ["adsh", "cik", "name", "sic", "countryba", "stprba", "cityba", "zipba", "bas1", "bas2", "baph",
            "countryma", "stprma", "cityma", "zipma", "mas1", "mas2", "countryinc", "stprinc", "ein", "former",
            "changed", "afs", "wksi", "fye", "form", "period", "fy", "fp", "filed", "accepted", "prevrpt", "detail",
            "instance", "nciks", "aciks", "source_quarter"]


def fsds_sub(spark):
    raw, n, bronze = read_bronze_parquet(spark, "fsds_sub", SUB_COLS)
    raw = with_raw_hash(raw, "source_quarter")
    spec = [("adsh", "adsh", "str"), ("cik_int", "cik", "long"), ("name", "name", "str"), ("sic", "sic", "int")]
    spec += [(c, c, "upper" if c.startswith(("country", "stpr")) else "str")
             for c in ["countryba", "stprba", "cityba", "zipba", "bas1", "bas2", "baph", "countryma", "stprma",
                       "cityma", "zipma", "mas1", "mas2", "countryinc", "stprinc", "ein", "former"]]
    spec += [("changed", "changed", "date8"), ("afs", "afs", "upper"), ("wksi", "wksi", "bool01"),
             ("fye", "fye", "str"), ("form", "form", "upper"), ("period", "period", "date8"), ("fy", "fy", "int"),
             ("fp", "fp", "upper"), ("filed", "filed", "date8"), ("accepted", "accepted", "ts"),
             ("prevrpt", "prevrpt", "bool01"), ("detail", "detail", "bool01"), ("instance", "instance", "str"),
             ("nciks", "nciks", "int"), ("aciks", "aciks", "str"), ("source_quarter", "source_quarter", "str")]
    norm = count_where(
        raw,
        cik_padded=F.length(F.trim("cik")) < 10,
        name_whitespace_fixed=F.col("name") != F.trim(F.regexp_replace("name", r"\s+", " ")),
        fye_padded=F.trim("fye").rlike(r"^\d{3}$"),
    )
    df, failures = apply_types(raw, spec)
    zipba, fix_ba = us_zip_fix(F.col("zipba"), F.col("countryba") == "US")
    zipma, fix_ma = us_zip_fix(F.col("zipma"), F.col("countryma") == "US")
    tk_raw, tk = instance_ticker(F.col("instance"))
    norm.update(count_where(df, zipba_leading_zero_restored=fix_ba, zipma_leading_zero_restored=fix_ma,
                            names_with_diacritics_stripped=normalize_name("name") != collapse_upper(F.col("name")),
                            instance_ticker_null=tk.isNull(),
                            instance_ticker_trailing_date_stripped=F.upper(tk_raw) != tk))
    df = (df.withColumn("cik", cik10(F.col("cik_int")))
            .withColumn("instance_ticker_raw", tk_raw).withColumn("instance_ticker", tk)
            .withColumn("name_normalized", normalize_name("name"))
            .withColumn("zipba", zipba).withColumn("zipma", zipma)
            .withColumn("fye", F.when(F.col("fye").rlike(r"^\d{3}$"), F.lpad("fye", 4, "0")).otherwise(F.col("fye"))))
    first = ["adsh", "cik", "cik_int", "name", "name_normalized"]
    df = df.select(*first, *[c for c in df.columns if c not in first])
    write_table("fsds_sub", df, n, ["adsh"], ["adsh", "cik"], "source_quarter",
                {**bronze, "normalization": norm, "type_failures": failures}).unpersist()


NUM_COLS = ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg", "value", "footnote", "source_quarter"]


def fsds_num(spark):
    raw, n, bronze = read_bronze_parquet(spark, "fsds_num", NUM_COLS)
    raw = with_raw_hash(raw, "source_quarter")
    spec = [("adsh", "adsh", "str"), ("tag", "tag", "str"), ("version", "version", "str"), ("ddate", "ddate", "date8"),
            ("qtrs", "qtrs", "int"), ("uom", "uom", "str"), ("segments", "segments", "str"), ("coreg", "coreg", "str"),
            ("value", "value", "decimal"), ("footnote", "footnote", "str"), ("source_quarter", "source_quarter", "str")]
    norm = count_where(
        raw,
        segments_empty_to_null=F.trim("segments") == "",
        coreg_empty_to_null=F.trim("coreg") == "",
        footnote_empty_to_null=F.trim("footnote") == "",
        value_null_in_source=F.col("value").isNull(),
        # decimal(28,4) keeps 4 decimals: count values with a non-zero digit beyond the 4th (would be rounded).
        value_rounded_beyond_4_decimals=F.col("value").rlike(r"\.\d{4}\d*[1-9]"),
        value_scientific_notation=F.col("value").rlike("[eE]"),
    )
    df, failures = apply_types(raw, spec)  # value failures = overflow of decimal(28,4)
    # FSDS's documented unique key for num; segments/coreg NULL = company-level, consolidated value.
    key = ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg"]
    out = write_table("fsds_num", df, n, key, ["adsh", "tag", "version", "ddate", "qtrs", "uom"], "source_quarter",
                      {**bronze, "normalization": norm, "type_failures": failures})
    conflicting = out.filter("is_duplicate").groupBy(*key).agg(F.countDistinct("value").alias("v")).filter("v > 1").count()
    RESULTS["tables"]["fsds_num"]["key_duplicate_keys_with_different_values"] = conflicting
    out.unpersist()


# ---------------------------------------------------------------- Stooq


STOOQ_COLS = ["ticker", "per", "date", "time", "open", "high", "low", "close", "vol", "openint", "source_file"]


def stooq_prices(spark):
    raw, n, bronze = read_bronze_parquet(spark, "stooq_prices", STOOQ_COLS)
    raw = with_raw_hash(raw, "source_file")
    spec = [("ticker_raw", "ticker", "str"), ("per", "per", "upper"), ("trade_date", "date", "date8"),
            ("time", "time", "str"), ("open", "open", "double"), ("high", "high", "double"), ("low", "low", "double"),
            ("close", "close", "double"), ("volume", "vol", "double"), ("openint", "openint", "long"),
            ("source_file", "source_file", "str")]
    df, failures = apply_types(raw, spec)
    df = df.withColumn("ticker", norm_ticker(F.col("ticker_raw")))
    df = df.select("ticker", *[c for c in df.columns if c != "ticker"])

    tickers = df.select("ticker_raw", "ticker").distinct().persist()
    norm = count_where(
        tickers,
        distinct_raw_tickers=F.lit(True),
        raw_tickers_with_us_suffix_stripped=F.upper(F.trim("ticker_raw")).rlike(r"\.US$"),
        raw_tickers_with_separator_changed=F.regexp_replace(F.upper(F.trim("ticker_raw")), r"\.US$", "").rlike("[./]"),
        raw_tickers_preferred_underscore_to_dash_p=F.regexp_replace(F.upper(F.trim("ticker_raw")), r"\.US$", "")
        .rlike(PREFERRED_UNDERSCORE),
        raw_tickers_null_after_normalization=F.col("ticker").isNull(),
    )
    collisions = (tickers.groupBy("ticker").agg(F.sort_array(F.collect_set("ticker_raw")).alias("raw"))
                         .filter(F.size("raw") > 1).orderBy("ticker").collect())
    norm["distinct_normalized_tickers"] = tickers.select("ticker").distinct().count()
    norm["normalized_tickers_from_more_than_one_raw_ticker"] = len(collisions)
    tickers.unpersist()
    write_table("stooq_prices", df, n, ["ticker", "trade_date"], ["ticker", "trade_date"], "source_file",
                {**bronze, "normalization": norm, "type_failures": failures,
                 "ticker_collisions": [{"ticker": r["ticker"], "raw_tickers": r["raw"]} for r in collisions[:50]]}
                ).unpersist()


# ---------------------------------------------------------------- EDGAR companyfacts

CF = CONFIG["silver"]["companyfacts"]
CF_MIN_FILED = CF["min_filed"]          # fact values filed before this are counted, not exploded
CF_TAXONOMIES = list(CF["taxonomies"])  # [] = every taxonomy
# One element of facts.<taxonomy>.<tag>.units.<unit>[]. Every field is read as a string, numbers included (Spark keeps
# the JSON number's text), so the raw-value hash sees exactly the source text; typing happens below.
CF_VALUE = T.StructType([T.StructField(f, T.StringType()) for f in
                         ["start", "end", "val", "accn", "fy", "fp", "form", "filed", "frame"]])
CF_FACT = T.StructType([T.StructField("label", T.StringType()), T.StructField("description", T.StringType()),
                        T.StructField("units", T.MapType(T.StringType(), T.ArrayType(CF_VALUE)))])
# Taxonomies and tags are JSON object keys (12k distinct tags), so they are maps, never inferred struct fields.
CF_SCHEMA = T.StructType([T.StructField("_id", T.StringType()), T.StructField("cik", T.StringType()),
                          T.StructField("entityName", T.StringType()),
                          T.StructField("facts", T.MapType(T.StringType(), T.MapType(T.StringType(), CF_FACT)))])
CF_COVER = CONFIG["financial_tags"]["cover_shares"]


def cf_in_scope_value(v):
    """The filter of silver.companyfacts_facts on one value struct (NULL filed -> not in scope)."""
    return F.coalesce(v["filed"] >= F.lit(CF_MIN_FILED), F.lit(False))


def cf_taxonomy_ok(tax):
    return F.lit(True) if not CF_TAXONOMIES else tax.isin(CF_TAXONOMIES)


def read_companyfacts(spark) -> tuple[DataFrame, dict, dict]:
    """Bronze JSON lines -> one parsed row per document. Read as text + from_json with the explicit map schema:
    schema inference over ~12 GB of JSON with thousands of distinct tag keys is not an option."""
    prefix, manifest = latest_bronze(spark, "edgar_companyfacts")
    lines = spark.read.text(bronze_files(prefix, manifest))
    docs = lines.select(F.from_json("value", CF_SCHEMA, {"mode": "PERMISSIVE"}).alias("d")).select("d.*")
    # The JSON `cik` is a number in most documents, a zero-padded string in some and missing in a few: the 10-digit
    # _id (from the seed file name) fills the gaps. cik_json keeps what the document said.
    docs = docs.withColumnRenamed("cik", "cik_json").withColumn("cik", F.coalesce("cik_json", "_id"))
    return docs, manifest, {"bronze_prefix": prefix, "bronze_load_date": manifest["load_date"],
                            "manifest_rows": manifest["total_rows"]}


def cf_doc_counts(facts):
    """Per document, without exploding: taxonomies, tags, fact values, and fact values in silver's scope."""
    zero = F.lit(0).cast("long")

    def values(tags, keep=None):
        return F.aggregate(F.map_values(tags), zero, lambda acc, f: acc + F.aggregate(
            F.map_values(f["units"]), zero,
            lambda a2, arr: a2 + asize(arr if keep is None else F.filter(arr, keep)).cast("long")))

    taxonomies = F.map_entries(facts)
    return {
        "taxonomy_count": asize(F.map_keys(facts)),
        "tag_count": F.aggregate(F.map_values(facts), zero, lambda acc, t: acc + asize(F.map_keys(t)).cast("long")),
        "fact_count": F.aggregate(F.map_values(facts), zero, lambda acc, t: acc + values(t)),
        "facts_in_scope": F.aggregate(taxonomies, zero, lambda acc, e: acc + F.when(
            cf_taxonomy_ok(e["key"]), values(e["value"], cf_in_scope_value)).otherwise(zero)),
    }


def companyfacts(spark):
    docs, manifest, bronze = read_companyfacts(spark)

    # ---- pass 1 (one parse of the bronze JSON): one row per document with its counts -> companyfacts_companies
    counts = cf_doc_counts(F.col("facts"))
    flat = docs.select("_id", "cik", "cik_json", "entityName", *[c.alias(k) for k, c in counts.items()]).persist()
    n, corrupt, exploded_total, kept_total = flat.agg(
        F.count(F.lit(1)), F.sum(F.when(F.col("_id").isNull() | F.col("facts_in_scope").isNull(), 1).otherwise(0)),
        F.sum("fact_count"), F.sum("facts_in_scope")).first()
    exploded_total, kept_total = int(exploded_total or 0), int(kept_total or 0)
    if n != manifest["total_rows"] or corrupt:
        raise RuntimeError(f"edgar_companyfacts: read {n:,} docs ({corrupt} unparseable), manifest says {manifest['total_rows']:,}")
    print(f"edgar_companyfacts: {n:,} documents, {exploded_total:,} fact values ({kept_total:,} filed >= {CF_MIN_FILED}) "
          f"from {bronze['bronze_prefix']}")

    raw = with_raw_hash(flat.drop("cik_json"), None)
    norm = count_where(flat, cik_json_number_padded=F.length(F.trim("cik_json")) < 10,
                       cik_json_string_already_padded=F.length(F.trim("cik_json")) == 10,
                       cik_json_missing_taken_from_id=F.col("cik_json").isNull(),
                       id_differs_from_padded_cik=F.col("_id") != F.lpad(F.trim("cik"), 10, "0"))
    spec = [("cik_int", "cik", "long"), ("_id", "_id", "str"), ("entity_name", "entityName", "str"),
            ("taxonomy_count", "taxonomy_count", "int"), ("tag_count", "tag_count", "int"),
            ("fact_count", "fact_count", "long"), ("facts_in_scope", "facts_in_scope", "long")]
    companies, failures = apply_types(raw, spec)
    norm.update(count_where(companies, names_with_diacritics_stripped=normalize_name("entity_name")
                            != collapse_upper(F.col("entity_name")),
                            name_whitespace_fixed=F.col("entity_name") != F.regexp_replace("entity_name", r"\s+", " ")))
    companies = (companies.withColumn("cik", cik10(F.col("cik_int")))
                 .withColumn("entity_name_normalized", normalize_name("entity_name"))
                 .select("cik", "cik_int", "entity_name", "entity_name_normalized", "taxonomy_count", "tag_count",
                         "fact_count", "facts_in_scope", RAW_HASH))
    write_table("companyfacts_companies", companies, n, ["cik"], ["cik"], None,
                {**bronze, "normalization": norm, "type_failures": failures}).unpersist()
    flat.unpersist()

    # ---- pass 2: explode facts -> taxonomy -> tag -> unit -> values[]; keep values in scope (counted above)
    tax = docs.select("cik", F.explode("facts").alias("taxonomy", "tags")).filter(cf_taxonomy_ok(F.col("taxonomy")))
    tags = tax.select("cik", "taxonomy", F.explode("tags").alias("tag", "f"))
    units = tags.select("cik", "taxonomy", "tag", F.col("f.label").alias("label"),
                        F.explode("f.units").alias("unit", "vals"))
    vals = (units.select("cik", "taxonomy", "tag", "label", "unit", F.explode("vals").alias("v"))
            .filter(cf_in_scope_value(F.col("v")))
            .select("cik", "taxonomy", "tag", "label", "unit", *[F.col(f"v.{f}").alias(f) for f in CF_VALUE.names]))
    # Materialized once (second and last parse of the bronze JSON); every later pass reads this copy.
    fv_raw = with_raw_hash(vals, None).persist(StorageLevel.DISK_ONLY)
    exploded_kept = fv_raw.count()
    if exploded_kept != kept_total:
        raise RuntimeError(f"companyfacts_facts: exploded {exploded_kept:,} values, document counts say {kept_total:,}")
    norm = count_where(
        fv_raw,
        val_rounded_beyond_6_decimals=F.col("val").rlike(r"\.\d{6}\d*[1-9]"),
        val_scientific_notation=F.col("val").rlike("[eE]"),
        frame_null=F.col("frame").isNull(),
        start_null_instant_fact=F.col("start").isNull(),
    )
    spec = [("cik", "cik", "str"), ("taxonomy", "taxonomy", "str"), ("tag", "tag", "str"), ("label", "label", "str"),
            ("unit", "unit", "str"), ("period_start", "start", "date"), ("period_end", "end", "date"),
            ("val", "val", "decimal38"), ("accn", "accn", "str"), ("fy", "fy", "int"), ("fp", "fp", "upper"),
            ("form", "form", "upper"), ("filed", "filed", "date"), ("frame", "frame", "str")]
    fv, failures = apply_types(fv_raw, spec)
    fv = fv.withColumn("cik", cik10(F.col("cik")))
    key = ["cik", "taxonomy", "tag", "unit", "accn", "period_start", "period_end"]
    out = write_table("companyfacts_facts", fv, kept_total, key, ["cik", "taxonomy", "tag", "unit", "accn", "period_end"],
                      None, {**bronze, "normalization": norm, "type_failures": failures,
                             "fact_values_in_documents": exploded_total,
                             "filtered_out_before_explode": exploded_total - kept_total,
                             "filter": {"min_filed": CF_MIN_FILED, "taxonomies": CF_TAXONOMIES or "all"}})
    conflicting = out.filter("is_duplicate").groupBy(*key).agg(F.countDistinct("val").alias("v")).filter("v > 1").count()
    RESULTS["tables"]["companyfacts_facts"]["key_duplicate_keys_with_different_values"] = conflicting
    out.unpersist()
    fv_raw.unpersist()


# ---------------------------------------------------------------- cross-table checks + report


def join_checks(spark):
    """Join-key coverage across silver tables (the joins themselves are Step 5)."""
    t = lambda name: spark.table(f"{NAMESPACE}.{name}")
    scope = t("fsds_sub").filter(F.col("form").isin(CONFIG["scope"]["forms"])).select("adsh", "cik", "instance_ticker")
    sub_ciks = t("fsds_sub").select("cik").distinct()
    scope_ciks = scope.select("cik").distinct()
    companies = t("companyfacts_companies").select("cik")
    stooq_t = t("stooq_prices").select("ticker").distinct()
    cover = (t("companyfacts_facts").filter((F.col("taxonomy") == CF_COVER["taxonomy"]) & (F.col("tag") == CF_COVER["tag"])
                                            & (F.col("unit") == CF_COVER["unit"]))
             .select("cik", F.col("accn").alias("adsh")).distinct())
    RESULTS["checks"] = {
        "fsds_distinct_ciks": sub_ciks.count(),
        "fsds_ciks_with_an_in_scope_10k_10q": scope_ciks.count(),
        "in_scope_ciks_found_in_companyfacts_companies": scope_ciks.join(companies, "cik", "left_semi").count(),
        "companyfacts_companies_found_in_fsds": companies.join(sub_ciks, "cik", "left_semi").count(),
        "in_scope_filings": scope.count(),
        "in_scope_filings_with_a_cover_shares_fact_for_their_accn": scope.join(cover, ["cik", "adsh"], "left_semi").count(),
        "in_scope_filings_with_an_instance_ticker": scope.filter(F.col("instance_ticker").isNotNull()).count(),
        "in_scope_filings_whose_instance_ticker_is_a_stooq_ticker": scope.join(
            stooq_t.withColumnRenamed("ticker", "instance_ticker"), "instance_ticker", "left_semi").count(),
    }


def drop_legacy_tables(spark):
    """Drop tables of the earlier design so the Glue catalog lists only current tables (data files purged)."""
    existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN {NAMESPACE}").collect()}
    dropped = []
    for name in SILVER.get("dropped_tables", []):
        if name in existing:
            spark.sql(f"DROP TABLE {NAMESPACE}.{name} PURGE")
            dropped.append(name)
    if dropped:
        print(f"Dropped legacy silver tables: {', '.join(dropped)}")
    RESULTS["dropped_legacy_tables"] = dropped


def write_report(seconds: float):
    RESULTS["generated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    RESULTS["runtime_seconds"] = round(seconds, 1)
    RESULTS["catalog"] = {"type": CATALOG_TYPE, "name": CATALOG, "namespace": SILVER["namespace"],
                          "warehouse": WAREHOUSE, "s3_endpoint": S3_ENDPOINT or "AWS S3"}
    base = APP / SILVER["counts_file"]
    base.with_suffix(".json").write_text(json.dumps(RESULTS, indent=2, default=str) + "\n")

    tables = RESULTS["tables"]
    lines = ["# Step 4 Cleaning Counts", "",
             f"Generated {RESULTS['generated_at']} by `spark/jobs/silver.py` in {RESULTS['runtime_seconds']} s. "
             f"Iceberg catalog `{CATALOG}` (type `{CATALOG_TYPE}`), namespace `{SILVER['namespace']}`, "
             f"warehouse `{WAREHOUSE}` on {S3_ENDPOINT or 'AWS S3'}. Full detail: [step4_cleaning_counts.json](step4_cleaning_counts.json).", "",
             "Exact duplicates of the raw source rows (every column except the lineage column identical, compared as "
             "the original strings) are removed first; rows whose raw values differ but become identical after typing "
             "(e.g. beyond decimal(28,4) scale, blank vs NULL) are removed next and counted separately. Rows that share "
             "a natural key but differ elsewhere are kept and flagged (`is_duplicate`, `dup_count`). The raw-duplicate "
             "count is re-derived independently from the bronze files by Step 6 (`validate.py`).", "",
             "| Silver table | Bronze load | Rows in | Exact raw dups removed | Collapsed after typing | Rows out | "
             "In = out + removed + collapsed | Natural key | Rows flagged (key dup) | Keys duplicated | NULL key rows |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    for name, m in tables.items():
        lines.append(f"| `{m['iceberg_table']}` | {m['bronze_load_date']} | {m['rows_in']:,} | "
                     f"{m['exact_duplicates_removed']:,} | {m.get('collapsed_after_typing', 0):,} | {m['rows_out']:,} | "
                     f"{'yes' if m['reconciles'] else 'no'} | "
                     f"`{', '.join(m['natural_key'])}` | {m['key_duplicate_rows_flagged']:,} | "
                     f"{m['key_duplicate_keys']:,} | {m['null_required_key_rows']:,} |")
    lines += ["", "## Normalization fixes", "", "| Table | Fix | Count |", "|---|---|---|"]
    for name, m in tables.items():
        for k, v in m.get("normalization", {}).items():
            lines.append(f"| `{name}` | {k.replace('_', ' ')} | {v:,} |")
    if "key_duplicate_keys_with_different_values" in tables.get("fsds_num", {}):
        lines.append(f"| `fsds_num` | duplicated keys whose `value` differs | "
                     f"{tables['fsds_num']['key_duplicate_keys_with_different_values']:,} |")
    lines += ["", "## Type-cast failures (non-blank source value that became NULL)", ""]
    bad = [(name, k, v) for name, m in tables.items() for k, v in m["type_failures"].items() if v]
    checked = sum(len(m["type_failures"]) for m in tables.values())
    lines += [f"{checked} typed columns checked; {len(bad)} with failures."]
    if bad:
        lines += ["", "| Table | Column | Failed values |", "|---|---|---|"]
        lines += [f"| `{t}` | `{c}` | {v:,} |" for t, c, v in bad]
    cf = tables.get("companyfacts_facts")
    if cf:
        lines += ["", "## companyfacts: exploded fact values and the scope filter", "",
                  "Every value under `facts.<taxonomy>.<tag>.units.<unit>[]` of every document is one potential row. "
                  f"Only values with `filed >= {cf['filter']['min_filed']}` (taxonomies: {cf['filter']['taxonomies']}) are "
                  "exploded into `companyfacts_facts` (`[silver.companyfacts]`); the rest are counted here, so "
                  "values in documents = filtered + rows in, and rows in = rows out + exact dups + collapsed.", "",
                  "| Fact values in documents | Filtered out (filed before the cutoff) | Exploded (rows in) | Rows out |",
                  "|---|---|---|---|",
                  f"| {cf['fact_values_in_documents']:,} | {cf['filtered_out_before_explode']:,} | {cf['rows_in']:,} | "
                  f"{cf['rows_out']:,} |", "",
                  f"Natural-key duplicates whose `val` differs: {cf.get('key_duplicate_keys_with_different_values', 0):,} keys."]
    if RESULTS.get("dropped_legacy_tables"):
        lines += ["", "Legacy tables dropped from the catalog this run: "
                  + ", ".join(f"`{t}`" for t in RESULTS["dropped_legacy_tables"]) + "."]
    coll = tables.get("stooq_prices", {}).get("ticker_collisions", [])
    lines += ["", "## Stooq tickers that collapse to the same normalized ticker", "",
              f"{tables.get('stooq_prices', {}).get('normalization', {}).get('normalized_tickers_from_more_than_one_raw_ticker', 0)} normalized tickers."]
    lines += [f"- `{c['ticker']}` <- {', '.join(f'`{r}`' for r in c['raw_tickers'])}" for c in coll]
    lines += ["", "## Join-key checks across silver tables", "", "| Check | Count |", "|---|---|"]
    lines += [f"| {k.replace('_', ' ')} | {v:,} |" for k, v in RESULTS["checks"].items()]
    base.with_suffix(".md").write_text("\n".join(lines) + "\n")


def main():
    t0 = time.monotonic()
    spark = spark_session("silver")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    drop_legacy_tables(spark)
    steps = {"fsds_sub": fsds_sub, "fsds_num": fsds_num, "stooq_prices": stooq_prices, "companyfacts": companyfacts}
    selected = sys.argv[1:] or list(steps)
    if unknown := set(selected) - set(steps):
        sys.exit(f"Unknown step(s): {', '.join(sorted(unknown))}")
    counts_json = APP / f"{SILVER['counts_file']}.json"
    if set(selected) != set(steps) and counts_json.exists():
        legacy = set(SILVER.get("dropped_tables", []))
        RESULTS["tables"] = {k: v for k, v in json.loads(counts_json.read_text())["tables"].items()
                             if k not in legacy}  # keep the other current tables' counts
    for name in selected:
        steps[name](spark)
    join_checks(spark)
    for name, m in RESULTS["tables"].items():
        if not m["reconciles"]:
            raise RuntimeError(f"{name}: rows do not reconcile")
    write_report(time.monotonic() - t0)
    print(f"Silver complete in {time.monotonic() - t0:.0f}s; counts in {SILVER['counts_file']}.md")
    spark.stop()


if __name__ == "__main__":
    main()
