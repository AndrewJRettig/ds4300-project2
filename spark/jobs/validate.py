"""Step 6: validate the whole pipeline end to end.

1. Count reconciliation, per dataset and hop: Step 2 baseline -> source now -> bronze manifest -> bronze files
   (read back from S3, exactly the files the manifest lists) -> silver Iceberg tables -> gold Iceberg tables. Every
   difference gets a computed explanation (exact duplicates removed, arrays exploded into child tables, filings
   outside 10-K/10-Q, join failures). Exact duplicates are recounted here independently, on the raw bronze strings,
   and must equal what silver reports. A difference the documented removals do not account for fails the job.
2. Key checks: NULL counts and uniqueness of join keys in gold and silver, plus referential checks
   (every gold key exists in the silver table it was joined from).
3. Three record traces (trace_records.py), source -> bronze -> silver -> gold, with gold values recomputed from source.

Writes docs/step6_validation.{json,md} (and docs/step6_traces.{json,md}); exits 1 if anything fails.
Usage: spark-submit validate.py   (needs PG_DSN, MONGO_URI and the AWS/Floci env vars)
"""

from __future__ import annotations

import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone

import psycopg
from pymongo import MongoClient
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import trace_records as tracer
from common import (APP, BRONZE, CATALOG, CONFIG, NAMESPACE as SILVER_NS, SILVER, bronze_files, latest_bronze,
                    spark_session)

GOLD = CONFIG["gold"]
GOLD_NS = f"{CATALOG}.{GOLD['namespace']}"
VAL = CONFIG["validation"]
FORMS = CONFIG["scope"]["forms"]
# Lineage columns that do not take part in "exact duplicate" (same as silver.py's dedupe): the FSDS quarterly file a
# row came from and the Stooq file.
LINEAGE = {"fsds_sub": "source_quarter", "fsds_num": "source_quarter", "stooq_prices": "source_file"}
DOCS = APP / "docs"

REPORT: dict = {"reconciliation": [], "summary": [], "key_checks": [], "traces": [], "failures": []}


def n(v) -> str:
    return f"{v:,}" if isinstance(v, int) else ("–" if v is None else str(v))


def hop(dataset: str, step: str, from_label: str, from_rows, to_label: str, to_rows, explanation: str,
        ok: bool | None = None):
    """ok=None: informational (rows are aggregated/looked up, not carried one-to-one)."""
    status = "INFO" if ok is None else ("PASS" if ok else "FAIL")
    diff = to_rows - from_rows if isinstance(from_rows, int) and isinstance(to_rows, int) else None
    REPORT["reconciliation"].append({"dataset": dataset, "hop": step, "from": from_label, "from_rows": from_rows,
                                     "to": to_label, "to_rows": to_rows, "difference": diff,
                                     "explanation": explanation, "status": status})
    print(f"  [{status}] {dataset} {step}: {n(from_rows)} -> {n(to_rows)}")
    if status == "FAIL":
        REPORT["failures"].append(f"count: {dataset} {step}: {n(from_rows)} -> {n(to_rows)} ({explanation})")


def load_json(rel: str) -> dict:
    p = APP / f"{rel}.json"
    return json.loads(p.read_text()) if p.exists() else {}


# ---------------------------------------------------------------- 1. counts


def source_counts() -> dict:
    live = {}
    with psycopg.connect(os.environ["PG_DSN"]) as conn, conn.cursor() as cur:
        for obj in ("fsds.sub", "fsds.num", "prices.daily"):
            cur.execute(f"SELECT count(*) FROM {obj}")
            live[obj] = cur.fetchone()[0]
    with MongoClient(os.environ["MONGO_URI"]) as mongo:
        for spec in BRONZE["datasets"].values():
            if spec["source"] == "mongo":
                db, coll = spec["object"].split(".", 1)
                live[spec["object"]] = mongo[db][coll].count_documents({})
    return live


# companyfacts parse schema for the recount (written here, not imported from silver.py): taxonomy and tag levels are
# JSON object keys, so maps; every leaf is read as its raw JSON text.
CF_VALUE_FIELDS = ["start", "end", "val", "accn", "fy", "fp", "form", "filed", "frame"]
CF_BRONZE_SCHEMA = T.StructType([
    T.StructField("_id", T.StringType()), T.StructField("cik", T.StringType()),
    T.StructField("facts", T.MapType(T.StringType(), T.MapType(T.StringType(), T.StructType([
        T.StructField("label", T.StringType()),
        T.StructField("units", T.MapType(T.StringType(), T.ArrayType(T.StructType(
            [T.StructField(f, T.StringType()) for f in CF_VALUE_FIELDS]))))]))))])
CF = CONFIG["silver"]["companyfacts"]
COVER = CONFIG["financial_tags"]["cover_shares"]


def asize(c):
    return F.greatest(F.size(c), F.lit(0))


def raw_duplicates(df: DataFrame, exclude: list[str], rows: int) -> int:
    """Rows that are exact duplicates of another row on every raw column except `exclude` (lineage)."""
    return rows - df.select(*[c for c in df.columns if c not in exclude]).distinct().count()


def companyfacts_recount(spark, files: list[str]) -> dict:
    """Independent recount over the bronze JSON lines: documents, distinct documents (exact duplicate lines), every
    fact value (explode, not silver's per-document aggregate), the values in silver's scope, and exact duplicates
    among those (all raw fields equal)."""
    lines = spark.read.text(files)
    r = lines.agg(F.count(F.lit(1)).alias("docs"),
                  F.countDistinct(F.xxhash64("value"), F.length("value"), F.md5("value")).alias("distinct_docs")).first()
    docs = lines.select(F.from_json("value", CF_BRONZE_SCHEMA).alias("d")).select("d.*")
    vals = (docs.select("cik", F.explode("facts").alias("taxonomy", "tags"))
            .select("cik", "taxonomy", F.explode("tags").alias("tag", "f"))
            .select("cik", "taxonomy", "tag", "f.label", F.explode("f.units").alias("unit", "vals"))
            .select("cik", "taxonomy", "tag", "label", "unit", F.explode("vals").alias("v"))
            .select("cik", "taxonomy", "tag", "label", "unit", *[F.col(f"v.{c}").alias(c) for c in CF_VALUE_FIELDS]))
    in_scope = F.coalesce(F.col("filed") >= F.lit(CF["min_filed"]), F.lit(False))
    if CF["taxonomies"]:
        in_scope = in_scope & F.col("taxonomy").isin(CF["taxonomies"])
    t = vals.agg(F.count(F.lit(1)).alias("all"), F.sum(in_scope.cast("long")).alias("kept")).first()
    kept = vals.filter(in_scope)
    return {"docs": r["docs"], "doc_dups": r["docs"] - r["distinct_docs"], "values": int(t["all"]),
            "kept": int(t["kept"] or 0), "kept_dups": int(t["kept"] or 0) - kept.distinct().count()}


def dedupe_explanation(m: dict, recounted: int) -> tuple[str, bool]:
    """Compare silver's reported exact-duplicate removals with the independent recount on raw bronze values."""
    removed, collapsed = m.get("exact_duplicates_removed"), m.get("collapsed_after_typing", 0)
    if removed is None:
        return "no step4 counts for this table", False
    if removed == recounted:
        text = (f"{recounted:,} exact duplicate raw rows (recounted here on the bronze strings = step4's {removed:,})")
    else:
        text = (f"MISMATCH: the bronze rows contain {recounted:,} exact duplicates but silver reports removing {removed:,}: "
                "silver's dedupe did not compare the raw source values (e.g. it compared typed values and merged rows "
                "that differ in the source)")
    text += (f"; {collapsed:,} rows whose raw values differ but became identical after typing removed (step4)"
             if collapsed else "; 0 rows collapsed after typing")
    return text, removed == recounted

def reconcile(spark):
    baseline = load_json("docs/step2_baseline_counts")
    step4 = load_json(SILVER["counts_file"]).get("tables", {})
    step5 = load_json(GOLD["counts_file"])
    REPORT["inputs"] = {"step2_generated_at": baseline.get("generated_at"), "step4_generated_at":
                        load_json(SILVER["counts_file"]).get("generated_at"), "step5_generated_at": step5.get("generated_at")}
    live = source_counts()
    silver = lambda name: spark.table(f"{SILVER_NS}.{name}")
    gold = lambda name: spark.table(f"{GOLD_NS}.{name}")
    summary = {}

    for dataset, spec in BRONZE["datasets"].items():
        obj, system = spec["object"], spec["source"]
        b = baseline.get(system, {}).get(obj, {})
        base_n = b.get("total", b.get("documents"))
        unit = "documents" if system == "mongo" else "rows"
        expl = "unchanged since bootstrap" if base_n == live[obj] else \
            "source changed after the Step 2 baseline was taken: rerun bootstrap so the baseline is current"
        if system == "mongo" and b.get("seed_files") not in (None, base_n):
            expl += (f"; note: {b['seed_files']:,} seed files vs {base_n:,} documents at bootstrap "
                     "(seed download still running when bootstrap ran)")
        hop(dataset, "Step 2 baseline -> source now", f"{system} `{obj}` (baseline)", base_n,
            f"{system} `{obj}` (live count)", live[obj], expl, base_n == live[obj])

        prefix, manifest = latest_bronze(spark, dataset)
        at_extract = manifest["counts"]["source_at_extract"]
        hop(dataset, "source -> bronze (extract)", f"{system} `{obj}` at extract", at_extract,
            f"manifest `{manifest['target']}`", manifest["total_rows"],
            f"copied unchanged ({manifest['format']}, {manifest['file_count']} file(s), load date {manifest['load_date']})"
            if at_extract == manifest["total_rows"] == live[obj] else
            f"extract does not match the source: {at_extract:,} {unit} at extract vs {live[obj]:,} in the source now "
            "(source reloaded after the extract): rerun extract_load and the downstream stages",
            at_extract == manifest["total_rows"] == live[obj])

        files = bronze_files(prefix, manifest)  # exactly the manifest's files, never a glob over the prefix
        if system == "postgres":
            bronze_df = spark.read.parquet(*files)
            actual = bronze_df.count()
        else:
            cf = companyfacts_recount(spark, files)
            actual = cf["docs"]
        hop(dataset, "bronze manifest -> bronze files read back", "manifest total_rows", manifest["total_rows"],
            f"{unit} read from the {len(files)} file(s) the manifest lists under {prefix.replace('s3a://', 's3://')}",
            actual, "every file listed in the manifest is present and complete" if actual == manifest["total_rows"] else
            "files in S3 do not match the manifest", actual == manifest["total_rows"])

        if system == "postgres":
            m = step4.get(dataset, {})
            s_rows = silver(dataset).count()
            recounted = raw_duplicates(bronze_df, [LINEAGE[dataset]], actual)
            expl, dup_ok = dedupe_explanation(m, recounted)
            collapsed = m.get("collapsed_after_typing", 0)
            ok = (dup_ok and s_rows == m.get("rows_out") and s_rows + recounted + collapsed == actual
                  and m.get("bronze_prefix") == prefix)
            expl += (f"; {m.get('key_duplicate_rows_flagged', 0):,} rows sharing a natural key "
                     f"`{', '.join(m.get('natural_key', []))}` kept and flagged `is_duplicate`")
            if s_rows + recounted + collapsed != actual:
                expl += f"; {actual - recounted - collapsed - s_rows:+,} rows unaccounted for"
            if m and m.get("bronze_prefix") != prefix:
                expl += f"; silver was built from {m.get('bronze_prefix')}, not the latest bronze load {prefix}"
            elif m and s_rows != m.get("rows_out"):
                expl += f"; silver has {s_rows:,} rows but step4 recorded {m.get('rows_out'):,}"
            hop(dataset, f"bronze -> silver.{dataset}", "bronze rows", actual, f"`silver.{dataset}`", s_rows, expl, ok)
            summary[dataset] = {"source": live[obj], "bronze": actual, "silver": {dataset: s_rows}}
        else:
            # One document -> one company row; facts exploded (taxonomy -> tag -> unit -> values[]) into the fact table,
            # filtered to the values filed on/after the cutoff.
            summary[dataset] = {"source": live[obj], "bronze": actual, "silver": {}}
            filtered = cf["values"] - cf["kept"]
            for table, src_rows, src_label, recounted, how in (
                    ("companyfacts_companies", actual, "bronze documents", cf["doc_dups"],
                     "one row per document (CIK) with its taxonomy/tag/fact-value counts"),
                    ("companyfacts_facts", cf["kept"],
                     f"{actual:,} documents -> {cf['values']:,} fact values, −{filtered:,} filed before "
                     f"{CF['min_filed']} = values in scope", cf["kept_dups"],
                     f"`facts.<taxonomy>.<tag>.units.<unit>[]` exploded: one row per fact value; {cf['values']:,} values "
                     f"= {filtered:,} filtered ([silver.companyfacts].min_filed) + {cf['kept']:,} exploded")):
                m = step4.get(table, {})
                s_rows = silver(table).count()
                dup_expl, dup_ok = dedupe_explanation(m, recounted)
                collapsed = m.get("collapsed_after_typing", 0)
                ok = (dup_ok and m.get("rows_in") == src_rows and s_rows == m.get("rows_out")
                      and s_rows + recounted + collapsed == src_rows and m.get("bronze_prefix") == prefix)
                if table == "companyfacts_facts":
                    ok = ok and m.get("fact_values_in_documents") == cf["values"] and \
                        m.get("filtered_out_before_explode") == filtered
                    if m.get("fact_values_in_documents") != cf["values"]:
                        how += f"; step4 reports {n(m.get('fact_values_in_documents'))} values in the documents"
                expl = f"{how}; {dup_expl}; {m.get('key_duplicate_rows_flagged', 0):,} key-duplicate rows flagged"
                if s_rows + recounted + collapsed != src_rows:
                    expl += f"; {src_rows - recounted - collapsed - s_rows:+,} rows unaccounted for"
                hop(dataset, f"bronze -> silver.{table}", src_label, src_rows, f"`silver.{table}`", s_rows, expl, ok)
                summary[dataset]["silver"][table] = s_rows

    # ---- silver -> gold, recomputed independently of gold.py and cross-checked with step5 counts.
    buckets = {f["bucket"]: f["count"] for f in step5.get("join_failures", [])}
    dataset_cf = next(d for d, sp in BRONZE["datasets"].items() if sp["object"] == "edgar.companyfacts")
    sub = silver("fsds_sub")
    sub_n = sub.count()
    scope = (sub.filter(F.col("form").isin(FORMS)).select("adsh", "cik", "cik_int", "filed", "instance_ticker")
             .dropDuplicates(["adsh"]))
    scope_n = scope.count()
    out_forms = (sub.filter(~F.col("form").isin(FORMS) | F.col("form").isNull()).groupBy("form").count()
                 .orderBy(F.desc("count"), "form").collect())
    companies = silver("companyfacts_companies").select("cik").distinct()
    stooq = silver("stooq_prices").filter(F.col("close") > 0).select("ticker").distinct()
    no_company = scope.join(companies, "cik", "left_anti").count()
    matched = scope.join(companies, "cik", "left_semi")
    # Ticker re-derived here (not gold.py's code): a filing's instance prefix matches a Stooq ticker exactly or after
    # removing '-' from the Stooq ticker; the company takes its latest matching filing's ticker; a ticker claimed by
    # several companies stays with the one claiming it in the most filings (then the lowest CIK).
    squashed = stooq.select("ticker", F.regexp_replace("ticker", "-", "").alias("instance_ticker"))
    hits = matched.join(squashed, "instance_ticker")
    hits = (hits.withColumn("_r", F.row_number().over(Window.partitionBy("adsh").orderBy(
        F.desc(F.col("ticker") == F.col("instance_ticker")), "ticker"))).filter("_r = 1"))
    latest = (hits.withColumn("_r", F.row_number().over(Window.partitionBy("cik").orderBy(F.desc("filed"), F.desc("adsh"))))
              .filter("_r = 1").select("cik", "cik_int", "ticker"))
    claims = hits.groupBy("cik", "ticker").count()
    tick_ciks = (latest.join(claims, ["cik", "ticker"])
                 .withColumn("_r", F.row_number().over(Window.partitionBy("ticker").orderBy(F.desc("count"), "cik_int")))
                 .filter("_r = 1").select("cik", "ticker"))
    tick_ciks.persist()
    no_ticker = matched.join(tick_ciks, "cik", "left_anti").count()
    expected_fr = scope_n - no_company - no_ticker
    fr = gold("filing_returns")
    fr_n = fr.count()
    top = ", ".join(f"{r['form']} {r['count']:,}" for r in out_forms[:6])
    hop("fsds_sub", "silver.fsds_sub -> filings in scope", "`silver.fsds_sub`", sub_n,
        f"distinct adsh with form in {FORMS}", scope_n,
        f"{sub_n - scope_n:,} filings are other forms (amendments and non-10-K/10-Q forms; top: {top})", True)
    s5_nc = buckets.get("in-scope filings whose CIK has no companyfacts document")
    s5_nt = buckets.get("filings (with a companyfacts document) whose company has no Stooq ticker")
    agree = s5_nc == no_company and s5_nt == no_ticker
    hop("fsds_sub", "filings in scope -> gold.filing_returns", f"in-scope filings", scope_n, "`gold.filing_returns`", fr_n,
        f"−{no_company:,} filings whose CIK has no companyfacts document (no XBRL facts at the SEC), −{no_ticker:,} "
        f"filings whose company's instance prefixes match no Stooq ticker (or lost a shared ticker); expected "
        f"{expected_fr:,}. Ticker derivation re-done here; "
        f"step5 join counts {'agree' if agree else f'DISAGREE ({s5_nc}, {s5_nt})'}",
        fr_n == expected_fr and agree)

    cv = gold("company_valuation")
    cv_n = cv.count()
    fr_ciks = fr.select("cik").distinct().count()
    tenk_ciks = fr.filter(F.col("form") == "10-K").select("cik").distinct().count()
    s5_q = buckets.get("companies with a Stooq ticker but no 10-K in scope")
    hop("fsds_sub", "gold.filing_returns -> gold.company_valuation", f"`gold.filing_returns` ({fr_ciks:,} distinct cik)",
        fr_n, "`gold.company_valuation`", cv_n,
        f"one row per company (latest 10-K) instead of per filing: {fr_ciks:,} companies, −{fr_ciks - tenk_ciks:,} with "
        f"only 10-Qs in scope (step5: {n(s5_q)}); expected {tenk_ciks:,}",
        cv_n == tenk_ciks and s5_q == fr_ciks - tenk_ciks)

    # companyfacts companies and facts that reach gold.
    in_scope_co = companies.join(scope.select("cik").distinct(), "cik", "left_semi")
    co_n, in_scope_n = companies.count(), in_scope_co.count()
    with_tk = in_scope_co.join(tick_ciks, "cik", "left_semi").count()
    gold_tk_ok = fr.select("cik", "ticker").distinct().join(tick_ciks, ["cik", "ticker"], "left_anti").count()
    hop("edgar_companyfacts", "silver.companyfacts_companies -> gold (distinct cik)", "`silver.companyfacts_companies`",
        co_n, "distinct cik in `gold.filing_returns`", fr_ciks,
        f"−{co_n - in_scope_n:,} with no in-scope 10-K/10-Q, −{in_scope_n - with_tk:,} whose instance prefixes match "
        f"no Stooq ticker (or lost a shared ticker); expected {with_tk:,}; gold (cik, ticker) pairs that differ from "
        f"the re-derived ticker: {gold_tk_ok:,}", fr_ciks == with_tk and gold_tk_ok == 0)
    cover = (silver("companyfacts_facts").filter((F.col("taxonomy") == COVER["taxonomy"]) & (F.col("tag") == COVER["tag"])
                                                 & (F.col("unit") == COVER["unit"]))
             .select("cik", F.col("accn").alias("adsh"), "period_end", "val"))
    fr_cover = fr.select("cik", "adsh").join(cover.select("cik", "adsh").distinct(), ["cik", "adsh"], "left_semi").count()
    fr_src = fr.filter(F.col("shares_source") == "companyfacts_cover").count()
    hop("edgar_companyfacts", "silver.companyfacts_facts -> gold (cover-page shares)", "`silver.companyfacts_facts`",
        summary[dataset_cf]["silver"]["companyfacts_facts"], "`gold.filing_returns` rows with shares_source = "
        "companyfacts_cover", fr_src,
        f"looked up, not carried: {cover.count():,} {COVER['taxonomy']}:{COVER['tag']} rows in silver; "
        f"{fr_cover:,} gold filings have one for their (cik, accn), {fr_src:,} use it (the rest had conflicting values "
        "at the latest date)", None)
    if fr_src > fr_cover:
        REPORT["failures"].append(f"count: {fr_src:,} gold filings use cover-page shares but only {fr_cover:,} have the fact")

    # fsds_num and stooq_prices are not carried row-for-row: facts become columns, prices are looked up.
    used = (silver("fsds_num").join(fr.select("adsh"), "adsh", "left_semi")
            .filter(F.col("segments").isNull() & F.col("coreg").isNull()
                    & F.col("tag").isin([t for ts in CONFIG["financial_tags"].values() if isinstance(ts, list)
                                         for t in ts])))
    used_n = used.count()
    hop("fsds_num", "silver.fsds_num -> gold (facts as columns)", "`silver.fsds_num`", silver("fsds_num").count(),
        "company-level facts with a configured tag for gold filings", used_n,
        "aggregated, not carried row-for-row: the matching current-period/prior-year facts become "
        "revenue_*, net_income_*, eps_diluted and diluted_shares columns of the gold rows", None)
    gold_tk = fr.select("ticker").distinct().count()
    px_n = summary["stooq_prices"]["silver"]["stooq_prices"]
    hop("stooq_prices", "silver.stooq_prices -> gold (price lookups)", "`silver.stooq_prices`", px_n,
        "distinct tickers in `gold.filing_returns`", gold_tk,
        f"looked up, not carried: {stooq.count():,} tickers in silver; each gold row reads the last close before the "
        f"filing's reaction date and the closes on trading days {GOLD['return_horizons']} from it", None)

    summary["fsds_sub"]["gold"] = {"filing_returns": fr_n, "company_valuation": cv_n}
    summary["fsds_num"]["gold"] = {"facts used (pivoted to columns)": used_n}
    summary["stooq_prices"]["gold"] = {"tickers used (price lookups)": gold_tk}
    summary[dataset_cf]["gold"] = {"companies in filing_returns": fr_ciks, "companies in company_valuation": cv_n,
                                   "filings using cover-page shares": fr_src}
    REPORT["summary"] = [{"dataset": k, **v} for k, v in summary.items()]
    for name, rows in (("filing_returns", fr_n), ("company_valuation", cv_n)):
        s5 = step5.get("gold_tables", {}).get(name, {}).get("rows")
        if s5 != rows:
            REPORT["failures"].append(f"count: gold.{name} has {rows:,} rows but step5 counts say {n(s5)}")


# ---------------------------------------------------------------- 2. key checks


def key_check(table: str, df: DataFrame, not_null: list[str], unique: list[str] | None, strict: bool,
              flagged: int | None = None, pattern: tuple[str, str] | None = None):
    """strict: duplicates fail. Otherwise duplicates must equal the count silver flagged (`flagged`)."""
    aggs = [F.count(F.lit(1)).alias("rows")] + [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in not_null]
    if pattern:
        aggs.append(F.sum((~F.col(pattern[0]).rlike(pattern[1])).cast("int")).alias("_bad_format"))
    r = df.agg(*aggs).first().asDict()
    nulls = {c: int(r[c] or 0) for c in not_null}
    entry = {"table": table, "rows": r["rows"], "not_null": nulls, "status": "PASS", "note": ""}
    problems = [f"{v:,} NULL {c}" for c, v in nulls.items() if v]
    if pattern:
        entry["format"] = {"column": pattern[0], "regex": pattern[1], "violations": int(r["_bad_format"] or 0)}
        if entry["format"]["violations"]:
            problems.append(f"{entry['format']['violations']:,} {pattern[0]} not matching {pattern[1]}")
    if unique:
        d = (df.groupBy(*unique).count().filter("count > 1")
             .agg(F.count(F.lit(1)).alias("keys"), F.sum("count").alias("rows")).first())
        dup_keys, dup_rows = int(d["keys"] or 0), int(d["rows"] or 0)
        entry.update(unique_key=unique, duplicate_keys=dup_keys, duplicate_rows=dup_rows, unique=dup_rows == 0)
        if dup_rows and (strict or dup_rows != flagged):
            problems.append(f"{dup_keys:,} duplicated keys ({dup_rows:,} rows)"
                            + ("" if strict else f", silver flagged {n(flagged)}"))
        elif dup_rows:
            entry["status"] = "WARN"
            entry["note"] = (f"not unique by design: {dup_rows:,} rows share a key and are flagged `is_duplicate` in "
                             "silver (= step4 count); gold resolves them")
    if problems:
        entry["status"] = "FAIL"
        entry["note"] = "; ".join(problems)
        REPORT["failures"].append(f"keys: {table}: {entry['note']}")
    REPORT["key_checks"].append(entry)
    print(f"  [{entry['status']}] {table} {unique or ''} {entry['note']}")


def ref_check(name: str, child: DataFrame, parent: DataFrame, cols: list[str]):
    missing = child.select(*cols).distinct().join(parent.select(*cols).distinct(), cols, "left_anti").count()
    entry = {"table": name, "rows": None, "referential": cols, "missing": missing,
             "status": "PASS" if missing == 0 else "FAIL",
             "note": "" if missing == 0 else f"{missing:,} keys not found in parent"}
    if missing:
        REPORT["failures"].append(f"keys: {name}: {missing:,} keys not found")
    REPORT["key_checks"].append(entry)
    print(f"  [{entry['status']}] {name}")


def key_checks(spark):
    step4 = load_json(SILVER["counts_file"]).get("tables", {})
    s = lambda name: spark.table(f"{SILVER_NS}.{name}")
    g = lambda name: spark.table(f"{GOLD_NS}.{name}")
    flagged = lambda t: step4.get(t, {}).get("key_duplicate_rows_flagged")
    CIK = ("cik", r"^\d{10}$")

    key_check("gold.filing_returns", g("filing_returns"), ["adsh", "cik", "ticker", "form", "filed"], ["adsh"], True, pattern=CIK)
    key_check("gold.company_valuation", g("company_valuation"), ["cik", "ticker", "adsh", "filed"], ["cik"], True, pattern=CIK)
    key_check("gold.company_valuation (adsh)", g("company_valuation"), [], ["adsh"], True)

    # Silver keys the gold joins rely on. fsds_num's natural key is documented as not unique (flagged).
    key_check("silver.fsds_sub", s("fsds_sub"), ["adsh", "cik"], ["adsh"], False, flagged("fsds_sub"), CIK)
    key_check("silver.fsds_num", s("fsds_num"), ["adsh", "tag", "version", "ddate", "qtrs", "uom"],
              ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg"], False, flagged("fsds_num"))
    key_check("silver.companyfacts_companies", s("companyfacts_companies"), ["cik"], ["cik"], False,
              flagged("companyfacts_companies"), CIK)
    key_check("silver.companyfacts_facts", s("companyfacts_facts"), ["cik", "taxonomy", "tag", "unit", "accn", "period_end"],
              ["cik", "taxonomy", "tag", "unit", "accn", "period_start", "period_end"], False,
              flagged("companyfacts_facts"), CIK)
    key_check("silver.stooq_prices", s("stooq_prices"), ["ticker", "trade_date"], ["ticker", "trade_date"], False,
              flagged("stooq_prices"))

    # Referential integrity: every gold key exists where it was joined from.
    fr, cv = g("filing_returns"), g("company_valuation")
    ref_check("gold.filing_returns.adsh in silver.fsds_sub.adsh", fr, s("fsds_sub"), ["adsh"])
    ref_check("gold.filing_returns.cik in silver.companyfacts_companies.cik", fr, s("companyfacts_companies"), ["cik"])
    ref_check("gold.company_valuation.cik in silver.companyfacts_companies.cik", cv, s("companyfacts_companies"), ["cik"])
    ref_check("gold.filing_returns.ticker in silver.stooq_prices.ticker", fr, s("stooq_prices"), ["ticker"])
    ref_check("gold.company_valuation.ticker in silver.stooq_prices.ticker", cv, s("stooq_prices"), ["ticker"])
    cover = (s("companyfacts_facts").filter((F.col("taxonomy") == COVER["taxonomy"]) & (F.col("tag") == COVER["tag"])
                                            & (F.col("unit") == COVER["unit"]))
             .select("cik", F.col("accn").alias("adsh"), F.col("val").cast("double").alias("cover_shares")))
    ref_check("gold.filing_returns (cik, adsh, cover_shares) in silver.companyfacts_facts cover-page facts",
              fr.filter(F.col("cover_shares").isNotNull()), cover, ["cik", "adsh", "cover_shares"])
    ref_check("gold.company_valuation (cik, adsh) in gold.filing_returns 10-Ks", cv,
              fr.filter(F.col("form") == "10-K"), ["cik", "adsh"])
    ref_check("silver.fsds_num.adsh in silver.fsds_sub.adsh", s("fsds_num"), s("fsds_sub"), ["adsh"])
    ref_check("silver.companyfacts_facts.cik in silver.companyfacts_companies.cik", s("companyfacts_facts"),
              s("companyfacts_companies"), ["cik"])


# ---------------------------------------------------------------- report


def write_report(seconds: float):
    REPORT["generated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    REPORT["runtime_seconds"] = round(seconds, 1)
    REPORT["passed"] = not REPORT["failures"]
    base = APP / VAL["counts_file"]
    base.with_suffix(".json").write_text(json.dumps(REPORT, indent=2, default=str) + "\n")
    icon = {"PASS": "PASS", "FAIL": "FAIL", "INFO": "INFO", "WARN": "WARN"}
    L = ["# Step 6 Validation Results", "",
         f"Generated {REPORT['generated_at']} by `spark/jobs/validate.py` (the `validate` compose service) in "
         f"{REPORT['runtime_seconds']} s. **Result: {'PASS' if REPORT['passed'] else 'FAIL'}** "
         f"({len(REPORT['failures'])} failure(s)). How to read this: "
         "[step6_validation_overview.md](step6_validation_overview.md). Full detail: "
         "[step6_validation.json](step6_validation.json).", "",
         "Inputs: " + ", ".join(f"{k.replace('_', ' ')} {v}" for k, v in REPORT.get("inputs", {}).items()), ""]
    if REPORT["failures"]:
        L += ["## Failures", ""] + [f"- {f}" for f in REPORT["failures"]] + [""]
    L += ["## Row counts: raw -> clean -> curated", "",
          "| Dataset | Source system | Bronze (raw) | Silver (clean) | Gold (curated) |", "|---|---|---|---|---|"]
    for r in REPORT["summary"]:
        L.append(f"| `{r['dataset']}` | {r['source']:,} | {r['bronze']:,} | "
                 + "<br>".join(f"`{k}` {v:,}" for k, v in r["silver"].items()) + " | "
                 + "<br>".join(f"{k} {v:,}" for k, v in r.get("gold", {}).items()) + " |")
    L += ["", "## Reconciliation by hop", "",
          "Status: PASS = counts reconcile with the documented removals; FAIL = unexplained difference (fails the job); "
          "INFO = rows are aggregated or looked up rather than carried one-to-one.", "",
          "| Dataset | Hop | From | Rows | To | Rows | Difference | Explanation | Status |",
          "|---|---|---|---|---|---|---|---|---|"]
    for r in REPORT["reconciliation"]:
        diff = "–" if r["difference"] is None else f"{r['difference']:+,}"
        L.append(f"| `{r['dataset']}` | {r['hop']} | {r['from']} | {n(r['from_rows'])} | {r['to']} | {n(r['to_rows'])} | "
                 f"{diff} | {r['explanation'].replace('|', '/')} | {icon[r['status']]} |")
    L += ["", "## Key checks", "", "NULL counts and uniqueness of join keys; referential checks confirm every gold key "
          "exists in the table it was joined from. WARN = duplicates that silver flags by design (not removed).", "",
          "| Table / check | Rows | NULL counts | Unique key | Duplicate keys (rows) | Status | Note |",
          "|---|---|---|---|---|---|---|"]
    for k in REPORT["key_checks"]:
        if "referential" in k:
            L.append(f"| {k['table']} | – | – | `{', '.join(k['referential'])}` | {k['missing']:,} missing | "
                     f"{icon[k['status']]} | {k['note']} |")
            continue
        nulls = ", ".join(f"{c} {v:,}" for c, v in k["not_null"].items()) or "–"
        if "format" in k:
            nulls += f"; `{k['format']['column']}` not 10 digits: {k['format']['violations']:,}"
        uk = f"`{', '.join(k['unique_key'])}`" if k.get("unique_key") else "–"
        dup = f"{k['duplicate_keys']:,} ({k['duplicate_rows']:,})" if k.get("unique_key") else "–"
        L.append(f"| `{k['table']}` | {k['rows']:,} | {nulls} | {uk} | {dup} | {icon[k['status']]} | {k['note']} |")
    L += ["", "## Record traces", "", "Full hop-by-hop tables: [step6_traces.md](step6_traces.md).", "",
          "| Record | adsh | cik | ticker | Gold table | Status |", "|---|---|---|---|---|---|"]
    for t in REPORT["traces"]:
        L.append(f"| {t['label']} | `{t['adsh']}` | `{t['cik']}` | `{t['ticker']}` | `gold.{t['gold_table']}` | "
                 f"{icon[t['status']]} {t['checks_matched']}/{t['checks']} recomputed fields match |")
    base.with_suffix(".md").write_text("\n".join(L) + "\n")


def main():
    t0 = time.monotonic()
    spark = spark_session("validate")
    for title, phase in (("Count reconciliation", reconcile), ("Key checks", key_checks)):
        print(title)
        try:
            phase(spark)
        except Exception as exc:  # e.g. a missing table: record it and still write the report
            traceback.print_exc()
            REPORT["failures"].append(f"{title.lower()} aborted: {str(exc).splitlines()[0]}")
    print("Record traces")
    try:
        traces = tracer.run(spark)
        for t in traces:
            REPORT["traces"].append({k: t[k] for k in ("label", "adsh", "cik", "ticker", "gold_table", "status")}
                                    | {"checks": len(t["recomputed"]),
                                       "checks_matched": sum(c["match"] for c in t["recomputed"])})
            REPORT["failures"] += [f"trace {t['adsh']}: {p}" for p in t["problems"]]
    except Exception as exc:  # still write the count/key results
        traceback.print_exc()
        REPORT["failures"].append(f"traces aborted: {str(exc).splitlines()[0]}")
    write_report(time.monotonic() - t0)
    spark.stop()
    print(f"Validation {'passed' if not REPORT['failures'] else 'FAILED'} in {time.monotonic() - t0:.0f}s; "
          f"see {VAL['counts_file']}.md")
    for f in REPORT["failures"]:
        print(f"  FAIL {f}")
    sys.exit(1 if REPORT["failures"] else 0)


if __name__ == "__main__":
    main()
