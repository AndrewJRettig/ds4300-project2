"""Step 5: silver Iceberg tables -> integrated gold Iceberg tables + join-failure accounting.

Join path (all keys normalized in Step 4):
  fsds_sub (10-K/10-Q) --cik--------------> companyfacts_companies (one document per company; gold requires one)
                       --(cik, adsh=accn)--> companyfacts_facts (dei:EntityCommonStockSharesOutstanding, cover page)
                       --instance_ticker---> stooq_prices.ticker (exact, else Stooq ticker without '-', e.g. BFB -> BF-B)
                       --adsh-------------> fsds_num (company-level financial facts)
The company's ticker = the derived ticker of its most recent in-scope filing whose instance prefix matches Stooq; a
ticker claimed by several CIKs goes to the CIK with the most filings claiming it (then the lowest CIK).

Writes (createOrReplace, so reruns replace):
  gold.filing_returns     one row per original 10-K/10-Q filing whose company has a companyfacts document and maps to
                          a Stooq ticker, with market cap at filing and size bucket (Q1)
  gold.company_valuation  one row per company (cik) as of its latest in-scope 10-K, with P/E and P/S (Q2)

Event date = reaction_date: the EDGAR acceptance date if accepted before the market close ([gold].market_close_et,
US Eastern), else the next calendar day. Returns run from the last close strictly before it to the k-th trading
day on/after it; the valuation price is the first close on/after it. P/E and P/S use EPS and share counts restated
for a split detected after the 10-K (Stooq prices are split-adjusted).
and docs/step5_join_counts.{json,md}: rows on each side of every join that fail to match, with examples
and the hypothesized reason. Every number in those files is computed here.

Usage: spark-submit gold.py
"""

from __future__ import annotations

import json
import re
import time
from datetime import date, datetime, timezone
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import APP, CATALOG, CONFIG, NAMESPACE as SILVER_NS, spark_session

GOLD = CONFIG["gold"]
TAGS = CONFIG["financial_tags"]
GOLD_NS = f"{CATALOG}.{GOLD['namespace']}"
FORMS = CONFIG["scope"]["forms"]  # single source for the in-scope forms (seed download, gold, validation)
QTRS_BY_FORM = {f: int(q) for f, q in GOLD["qtrs_by_form"].items()}
if set(FORMS) - set(QTRS_BY_FORM):
    raise ValueError(f"[gold].qtrs_by_form has no period length for {sorted(set(FORMS) - set(QTRS_BY_FORM))}")
HORIZONS = sorted(GOLD["return_horizons"])
GAP = int(GOLD["max_price_gap_days"])
WINDOW_MAX = {int(h): int(d) for h, d in GOLD["return_window_max_days"].items()}
if set(HORIZONS) - set(WINDOW_MAX):
    raise ValueError(f"[gold].return_window_max_days has no limit for horizons {sorted(set(HORIZONS) - set(WINDOW_MAX))}")
MARKET_CLOSE = GOLD["market_close_et"]  # "HH:MM", compared with the ET wall-clock time of fsds_sub.accepted
if not re.fullmatch(r"\d{2}:\d{2}", MARKET_CLOSE):
    raise ValueError(f"[gold].market_close_et must be HH:MM, got {MARKET_CLOSE!r}")
TOL = int(GOLD["prior_year_tolerance_days"])
N_EX = int(GOLD["examples_per_bucket"])
SHARES_TOL = float(GOLD["shares_scale_tolerance"])
PE_MIN, PE_MAX = float(GOLD["pe_min"]), float(GOLD["pe_max"])
PS_MIN, PS_MAX = float(GOLD["ps_min"]), float(GOLD["ps_max"])
SPLIT_FACTORS = sorted(float(k) for k in GOLD["split_factors"])
SPLIT_TOL = float(GOLD["split_tolerance"])
SPLIT_FALLBACK_RESTATE = bool(GOLD["split_fallback_restate"])

REVENUE_TAGS = TAGS["revenue"]
NI_TAGS = TAGS["net_income"]      # coalesced in config order (first tag with a current-period value)
EPS_TAGS = TAGS["eps_diluted"]    # coalesced in config order
WASO_TAG, CSO_TAG = TAGS["diluted_shares"]  # weighted-average diluted (flow) / shares outstanding (instant)
# FSDS records per-share amounts with uom "USD" (not "USD/shares"); share counts use "shares". Non-USD
# reporters (e.g. CNY, CAD) are excluded so ratios never mix currencies with USD Stooq prices.
UOM = {**{t: "USD" for t in REVENUE_TAGS + NI_TAGS + EPS_TAGS}, WASO_TAG: "shares", CSO_TAG: "shares"}
INSTANT_TAGS = {CSO_TAG}  # balance-sheet (point-in-time) facts have qtrs = 0
ALL_TAGS = list(UOM)
_q0 = sorted(CONFIG["scope"]["fsds_quarters"])[0]  # e.g. "2025q4" -> 2025-10-01
WINDOW_START = date(int(_q0[:4]), (int(_q0[-1]) - 1) * 3 + 1, 1)

# SIC division = range of the 2-digit major group; major group names from the SIC manual ([industry] in the config).
SIC_DIVISIONS = [tuple(d) for d in CONFIG["industry"]["sic_divisions"]]
SIC_MAJOR_GROUPS = {int(k): v for k, v in CONFIG["industry"]["sic_major_groups"].items()}
COVER = TAGS["cover_shares"]  # companyfacts (taxonomy, tag, unit) of the cover-page shares outstanding
EXCHANGE_BY_DIR = CONFIG["sources"]["stooq"]["exchange_by_dir"]
SIZE_SMALL_MAX, SIZE_LARGE_MIN = float(GOLD["size_small_max"]), float(GOLD["size_large_min"])
SHARES_SRC = {"cover": "companyfacts_cover", WASO_TAG: "fsds_diluted_weighted_avg", CSO_TAG: "fsds_shares_outstanding"}

REPORT: dict = {"funnel": [], "join_failures": [], "breakdowns": {}, "gold_tables": {}}


def silver(spark, name: str) -> DataFrame:
    return spark.table(f"{SILVER_NS}.{name}")


def first_per(df: DataFrame, key: list[str], order: list) -> DataFrame:
    """Deterministically keep one row per key (silver flags natural-key duplicates instead of dropping them)."""
    w = Window.partitionBy(*key).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def sic_major_group(c):
    """'36 Electronic & Other Electrical Equipment' from the 4-digit SIC (NULL for NULL/0 or an unknown group)."""
    major = F.floor(c / 100).cast("int")
    m = F.create_map(*[x for k, v in sorted(SIC_MAJOR_GROUPS.items()) for x in (F.lit(k), F.lit(f"{k:02d} {v}"))])
    return F.when(c.isNull() | (c == 0), None).otherwise(m[major])


def size_bucket(mcap):
    """small < [gold].size_small_max ($2B) <= mid < size_large_min ($10B) <= large; unknown without a market cap."""
    return (F.when(mcap.isNull(), "unknown").when(mcap < SIZE_SMALL_MAX, "small")
            .when(mcap < SIZE_LARGE_MIN, "mid").otherwise("large"))


def sic_division(c):
    major = F.floor(c / 100)
    expr = F.lit(None).cast("string")
    for lo, hi, label in reversed(SIC_DIVISIONS):
        expr = F.when(major.between(lo, hi), label).otherwise(expr)
    return F.when(c.isNull() | (c == 0), None).otherwise(expr)


def examples(df: DataFrame, cols: list[str], order: list[str] | None = None) -> list[dict]:
    rows = df.select(*cols).orderBy(*(order or cols)).limit(N_EX).collect()
    return [{k: (v.isoformat() if isinstance(v, (date, datetime)) else v) for k, v in r.asDict().items()} for r in rows]


def failure(side: str, bucket: str, df: DataFrame, unit: str, reason: str, ex_cols: list[str],
            distinct: str | None = None, order: list[str] | None = None) -> int:
    n = df.count()
    entry = {"side": side, "bucket": bucket, "count": n, "unit": unit, "reason": reason,
             "examples": examples(df, ex_cols, order) if n else []}
    if distinct:
        entry[f"distinct_{distinct}"] = df.select(distinct).distinct().count()
    REPORT["join_failures"].append(entry)
    print(f"  [{side}] {bucket}: {n:,} {unit}")
    return n


def funnel(step: str, df: DataFrame):
    r = df.agg(F.count(F.lit(1)).alias("f"), F.countDistinct("cik").alias("c")).first()
    REPORT["funnel"].append({"step": step, "filings": r["f"], "distinct_ciks": r["c"]})


def breakdown(name: str, df: DataFrame, col: str):
    rows = df.groupBy(col).count().orderBy(F.desc("count"), col).collect()
    REPORT["breakdowns"][name] = [{col: r[col], "count": r["count"]} for r in rows]


def historic_columns(spark, table: str) -> list[str]:
    """Top-level column names of every schema in the Iceberg table's history (what the Glue entry still lists)."""
    jvm = spark.sparkContext._jvm
    tbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    return [f.name() for sc in list(tbl.schemas().values()) for f in list(sc.columns())]


def write_gold(df: DataFrame, name: str, key: str) -> int:
    table = f"{GOLD_NS}.{name}"
    # If the columns changed (e.g. after a redesign), drop the table first: Iceberg's GlueCatalog keeps removed columns
    # in the Glue table definition (flagged non-current), and Floci's Athena (DuckDB) selects every Glue column, so a
    # query would fail on a column that no longer exists. Same schema -> createOrReplace keeps the table.
    if df.sparkSession.catalog.tableExists(table) and (df.sparkSession.table(table).columns != df.columns
                                                         or set(historic_columns(df.sparkSession, table)) - set(df.columns)):
        df.sparkSession.sql(f"DROP TABLE {table} PURGE")
        REPORT.setdefault("recreated_tables", []).append(name)
    df.writeTo(table).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    df.sparkSession.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{GOLD['namespace']}.{name}', "
                        f"older_than => TIMESTAMP '{now}', retain_last => 1)")
    t = df.sparkSession.table(table)
    r = t.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct(key).alias("keys")).first()
    if r["rows"] != r["keys"]:
        raise RuntimeError(f"{table}: {r['rows']:,} rows but {r['keys']:,} distinct {key}")
    REPORT["gold_tables"][name] = {"iceberg_table": table, "rows": r["rows"], "grain": key}
    print(f"  {table}: {r['rows']:,} rows")
    return r["rows"]


# ---------------------------------------------------------------- inputs


def accepted_after_close():
    """fsds_sub.accepted is EDGAR's acceptance time as US Eastern wall-clock time, stored without a zone. The Spark
    session time zone is pinned to UTC (common.py), so to_timestamp() kept the wall-clock digits and
    date_format() returns them unchanged: 'HH:mm' here is the ET hour and minute. NULL if accepted is NULL."""
    return F.when(F.col("accepted").isNotNull(), F.date_format("accepted", "HH:mm") >= F.lit(MARKET_CLOSE))


def reaction_date():
    """First calendar date on which the market could trade on the filing: the acceptance date if it was accepted
    before the close, else the next calendar day (non-trading days are skipped by the trading-day index). Falls
    back to `filed` when accepted is NULL."""
    acc_date = F.to_date("accepted")
    return (F.when(F.col("accepted").isNull(), F.col("filed"))
            .when(accepted_after_close(), F.date_add(acc_date, 1)).otherwise(acc_date))


def load_inputs(spark):
    sub = silver(spark, "fsds_sub")
    REPORT["inputs"] = {"fsds_sub_rows": sub.count()}
    filings = first_per(sub.filter(F.col("form").isin(FORMS)), ["adsh"], ["source_quarter"]).select(
        "adsh", "cik", F.col("cik_int"), F.col("name").alias("fsds_name"), F.col("sic").alias("fsds_sic"), "form",
        "fy", "fp", "period", "filed", "instance", "instance_ticker",
        # Stored as TIMESTAMP_NTZ (no zone) in gold: the digits are ET wall-clock time, not a UTC instant.
        F.col("accepted").cast("timestamp_ntz").alias("accepted"),
        accepted_after_close().alias("accepted_after_close"), reaction_date().alias("reaction_date")
    ).persist(StorageLevel.MEMORY_AND_DISK)

    companies = first_per(silver(spark, "companyfacts_companies"), ["cik"], ["cik_int"]).select(
        "cik", F.col("entity_name").alias("name"), "fact_count").persist()

    # Cover-page shares outstanding per (cik, accn) of an in-scope filing. A filing can report the fact for several
    # dates (or classes, but dimensional facts are not in companyfacts): the latest period_end wins. Distinct
    # values at that date that disagree are excluded (counted), like conflicting fsds_num facts.
    cover_all = (silver(spark, "companyfacts_facts")
                 .filter((F.col("taxonomy") == COVER["taxonomy"]) & (F.col("tag") == COVER["tag"])
                         & (F.col("unit") == COVER["unit"]) & F.col("val").isNotNull())
                 .join(filings.select("cik", F.col("adsh").alias("accn")), ["cik", "accn"], "left_semi"))
    latest_end = cover_all.groupBy("cik", "accn").agg(F.max("period_end").alias("period_end"),
                                                       F.countDistinct("period_end").alias("n_dates"))
    cover = (cover_all.join(latest_end, ["cik", "accn", "period_end"])
             .groupBy("cik", "accn", "period_end", "n_dates")
             .agg(F.countDistinct("val").alias("n_values"), F.min("val").cast("double").alias("cover_shares"))
             .withColumnRenamed("accn", "adsh").withColumnRenamed("period_end", "cover_shares_date")
             .persist())

    # One close per (ticker, trade_date): silver keeps collisions (e.g. 'BRK.B' and 'BRK-B' files) flagged.
    prices = first_per(silver(spark, "stooq_prices").filter(F.col("close") > 0), ["ticker", "trade_date"],
                       ["source_file"]).select("ticker", "trade_date", "close", "source_file")
    ex_dir = F.regexp_extract("source_file", "/(" + "|".join(EXCHANGE_BY_DIR) + ")/", 1)
    exchange = F.lit(None).cast("string")
    for d, name in EXCHANGE_BY_DIR.items():
        exchange = F.when(ex_dir == d, name).otherwise(exchange)
    stooq_tickers = (prices.groupBy("ticker").agg(F.min("trade_date").alias("first_trade"),
                                                   F.max("trade_date").alias("last_trade"),
                                                   F.min("source_file").alias("source_file"))
                     .withColumn("exchange", exchange).persist())
    prices = prices.drop("source_file")
    REPORT["inputs"].update({
        "in_scope_forms": FORMS, "companyfacts_companies": companies.count(),
        "cover_shares_facts_for_in_scope_filings": cover_all.count(),
        "stooq_distinct_tickers": stooq_tickers.count(),
        "stooq_last_trade_date": stooq_tickers.agg(F.max("last_trade")).first()[0].isoformat()})
    return filings, companies, cover, prices, stooq_tickers


def derive_tickers(filings: DataFrame, stooq_tickers: DataFrame):
    """Per filing: the Stooq ticker its instance prefix names (exact, else unique match after removing '-' from Stooq
    tickers, else the alphabetically first of several = 'ambiguous'). Per company: the ticker of its most recent filing
    with a match. A ticker claimed by several companies goes to the one with the most filings naming it, then the
    lowest CIK. Returns (filing matches, company tickers, contested losers)."""
    sq = stooq_tickers.select("ticker", "exchange", F.regexp_replace("ticker", "-", "").alias("_squashed"))
    cand = (filings.filter(F.col("instance_ticker").isNotNull())
            .select("adsh", "cik", "cik_int", "filed", "instance_ticker")
            .join(sq, F.col("instance_ticker") == F.col("_squashed")))
    w = Window.partitionBy("adsh")
    per_filing = (cand.withColumn("_exact", F.col("ticker") == F.col("instance_ticker"))
                  .withColumn("_any_exact", F.max("_exact").over(w))
                  .withColumn("_n", F.count(F.lit(1)).over(w))
                  .withColumn("ticker_match", F.when(F.col("_any_exact"), "exact").when(F.col("_n") == 1, "squashed")
                              .otherwise("ambiguous"))
                  .withColumn("candidates", F.concat_ws(",", F.sort_array(F.collect_list("ticker").over(w)))))
    per_filing = first_per(per_filing, ["adsh"], [F.desc("_exact"), "ticker"]).select(
        "adsh", "cik", "cik_int", "filed", "instance_ticker", "ticker", "exchange", "ticker_match", "candidates")
    per_filing = per_filing.persist()
    claims = per_filing.groupBy("cik", "ticker").agg(F.count(F.lit(1)).alias("_claims"))
    company = first_per(per_filing, ["cik"], [F.desc("filed"), F.desc("adsh")]).join(claims, ["cik", "ticker"])
    ranked = company.withColumn("_rank", F.row_number().over(
        Window.partitionBy("ticker").orderBy(F.desc("_claims"), "cik_int"))).withColumn(
        "_claimants", F.count(F.lit(1)).over(Window.partitionBy("ticker")))
    winners = ranked.filter("_rank = 1").select(
        "cik", "ticker", "exchange", "ticker_match", "instance_ticker", F.col("adsh").alias("ticker_source_adsh"),
        F.col("_claimants").alias("ticker_claimants")).persist()
    losers = ranked.filter("_rank > 1").join(
        ranked.filter("_rank = 1").select("ticker", F.col("cik").alias("winner_cik")), "ticker").persist()
    return per_filing, winners, losers


def load_facts(spark, filings: DataFrame) -> DataFrame:
    """Company-level facts (no segments/coreg) for the needed tags, one value per (adsh, tag, ddate, qtrs).
    Values that disagree for the same key (across versions / re-published quarters) are excluded and counted."""
    uom_ok = None
    for tag, uom in UOM.items():
        c = (F.col("tag") == tag) & (F.col("uom") == uom)
        uom_ok = c if uom_ok is None else uom_ok | c
    num = (silver(spark, "fsds_num")
           .filter(F.col("tag").isin(ALL_TAGS) & F.col("segments").isNull() & F.col("coreg").isNull()
                   & F.col("value").isNotNull() & uom_ok)
           .join(filings.select("adsh"), "adsh", "left_semi"))
    grouped = (num.groupBy("adsh", "tag", "ddate", "qtrs")
               .agg(F.countDistinct("value").alias("n_values"), F.min("value").alias("value"),
                    F.count(F.lit(1)).alias("n_rows"))
               .persist(StorageLevel.MEMORY_AND_DISK))
    conflicts = grouped.filter("n_values > 1")
    failure("fsds_num", "conflicting duplicate facts excluded", conflicts, "facts (adsh, tag, ddate, qtrs)",
            "Same filing/tag/period reported with different values (different taxonomy versions or a value restated "
            "in a later quarterly FSDS file). Not resolvable without the presentation file, so the fact is treated as "
            "missing rather than guessed.", ["adsh", "tag", "ddate", "qtrs"])
    return grouped.filter("n_values = 1").select("adsh", "tag", "ddate", "qtrs",
                                                 F.col("value").cast("double").alias("value")), grouped


def financials(filings: DataFrame, facts: DataFrame) -> DataFrame:
    """Per filing: current-period and prior-year values of each tag, then the revenue tag choice."""
    q = F.lit(None).cast("int")
    for form, n in QTRS_BY_FORM.items():
        q = F.when(F.col("form") == form, F.lit(n)).otherwise(q)
    f = filings.select("adsh", "period", q.alias("q"))
    j = facts.alias("x").join(f.alias("f"), "adsh")
    want_q = F.when(F.col("x.tag").isin(list(INSTANT_TAGS)), 0).otherwise(F.col("f.q"))
    j = j.filter(F.col("x.qtrs") == want_q)
    prior_target = F.add_months(F.col("f.period"), -12)
    cur = (j.filter(F.col("x.ddate") == F.col("f.period"))
           .groupBy("adsh").pivot("tag", ALL_TAGS).agg(F.first("value")))
    prior = (j.filter(F.abs(F.datediff(F.col("x.ddate"), prior_target)) <= TOL)
             .withColumn("dist", F.abs(F.datediff(F.col("x.ddate"), prior_target)))
             .groupBy("adsh").pivot("tag", ALL_TAGS).agg(F.min_by("value", "dist")))
    cur = cur.select("adsh", *[F.col(t).alias(f"cur__{t}") for t in ALL_TAGS])
    prior = prior.select("adsh", *[F.col(t).alias(f"pri__{t}") for t in ALL_TAGS])
    out = filings.select("adsh").join(cur, "adsh", "left").join(prior, "adsh", "left")

    def pick(tags):
        """First tag (config priority) with a current-period value; the prior year comes from the SAME tag, so
        growth never compares two different definitions."""
        tag, cur, pri = F.lit(None).cast("string"), F.lit(None).cast("double"), F.lit(None).cast("double")
        for t in reversed(tags):
            has = F.col(f"cur__{t}").isNotNull()
            tag = F.when(has, F.lit(t)).otherwise(tag)
            cur = F.when(has, F.col(f"cur__{t}")).otherwise(cur)
            pri = F.when(has, F.col(f"pri__{t}")).otherwise(pri)
        return tag, cur, pri

    rev_tag, rev_cur, rev_pri = pick(REVENUE_TAGS)
    _, ni_cur, ni_pri = pick(NI_TAGS)
    _, eps_cur, _ = pick(EPS_TAGS)
    return out.select(
        "adsh", rev_tag.alias("revenue_tag"), rev_cur.alias("revenue_current"), rev_pri.alias("revenue_prior_year"),
        ni_cur.alias("net_income_current"), ni_pri.alias("net_income_prior_year"), eps_cur.alias("eps_diluted"),
        F.col(f"cur__{WASO_TAG}").alias("_waso"), F.col(f"cur__{CSO_TAG}").alias("_cso"))


FSDS_SCALES = (1e3, 1e6)              # FSDS share counts are sometimes tagged in thousands/millions
COVER_SCALES = (1e-3, 1e-6, 1e3, 1e6)  # cover-page counts also come x1000 too large (e.g. PKG 89,213,394,000)


def shares_scale(shares, ni=None, eps=None, factors=FSDS_SCALES):
    """Some filers tag share counts in thousands/millions (e.g. 716.4 for 716.4M shares) or, on the cover page,
    x1000 too large. If shares x EPS does not reproduce net income (within SHARES_TOL) but shares x one of `factors`
    does, return that factor, else 1."""
    ni = F.col("net_income_current") if ni is None else ni
    eps = F.col("eps_diluted") if eps is None else eps
    usable = ni.isNotNull() & eps.isNotNull() & (ni != 0) & (eps != 0)

    def fits(k):
        return F.abs(shares * k * eps / ni - 1) <= SHARES_TOL

    out = F.when(~usable | fits(1), F.lit(1.0))
    for k in factors:
        out = out.when(fits(k), F.lit(k))
    return out.otherwise(F.lit(1.0))


def split_factors(spark, ratios: DataFrame) -> DataFrame:
    """ratios: (cik, split_share_ratio = later filing's share count / the 10-K's). Returns (cik, split_factor) for
    ratios within +/- SPLIT_TOL (relative) of a configured split factor k (forward split) or 1/k (reverse split).
    A join against the small factor table rather than a 30-branch CASE expression, which Spark would inline into
    every ratio column derived from it."""
    factors = spark.createDataFrame([(k,) for k in SPLIT_FACTORS] + [(1.0 / k,) for k in SPLIT_FACTORS],
                                    "split_factor double")
    dist = F.abs(F.col("split_share_ratio") / F.col("split_factor") - 1)
    hits = (ratios.filter(F.col("split_share_ratio") > 0).crossJoin(F.broadcast(factors))
            .filter(dist <= SPLIT_TOL).withColumn("_dist", dist))
    return first_per(hits, ["cik"], ["_dist", "split_factor"]).select("cik", "split_factor")


def price_points(filings_t: DataFrame, prices: DataFrame) -> DataFrame:
    """Per filing (adsh, ticker, reaction_date): base close = last close strictly before the reaction date; close
    on the k-th trading day on/after the reaction date for k in 1 and the return horizons."""
    px = (prices.join(filings_t.select("ticker").distinct(), "ticker", "left_semi")
          .withColumn("idx", F.row_number().over(Window.partitionBy("ticker").orderBy("trade_date")))
          .persist(StorageLevel.MEMORY_AND_DISK))
    last_idx = px.groupBy("ticker").agg(F.max("idx").alias("last_idx"))
    ft = filings_t.select("adsh", "ticker", "reaction_date")
    before = (ft.alias("f").join(px.alias("p"), (F.col("f.ticker") == F.col("p.ticker"))
                                 & (F.col("p.trade_date") < F.col("f.reaction_date")))
              .groupBy("f.adsh").agg(F.max("p.idx").alias("base_idx")))
    # base_idx = 0 when the ticker has no price before the reaction date: day k is then idx k (valuation price).
    out = (ft.join(before, "adsh", "left").join(last_idx, "ticker", "left")
           .withColumn("_has_base", F.col("base_idx").isNotNull())
           .withColumn("base_idx", F.coalesce("base_idx", F.lit(0))))
    p = px.select("ticker", "idx", "trade_date", "close")
    for k in [0] + [h for h in sorted(set([1] + HORIZONS))]:
        pk = p.select("ticker", F.col("idx").alias(f"_i{k}"), F.col("trade_date").alias(f"d{k}"),
                      F.col("close").alias(f"c{k}"))
        out = (out.withColumn(f"_i{k}", F.col("base_idx") + k)
               .join(pk, ["ticker", f"_i{k}"], "left").drop(f"_i{k}"))
    return out, px


# ---------------------------------------------------------------- main build


def build(spark):
    filings, companies, cover, prices, stooq_tickers = load_inputs(spark)
    funnel(f"fsds_sub filings with form in {FORMS} (amendments excluded)", filings)

    # ---- fsds_sub -> companyfacts_companies on cik
    sub_ciks = filings.select("cik").distinct()
    no_doc = filings.join(companies, "cik", "left_anti")
    failure("fsds_sub", "in-scope filings whose CIK has no companyfacts document", no_doc, "filings",
            "The SEC's bulk companyfacts.zip has no document for this CIK: the company has no XBRL financial data "
            "in the API (listed in data/seed/edgar/companyfacts_missing_ciks.txt when the seed was built). Gold requires "
            "a companyfacts document (name, cover-page shares), so these filings are left out.",
            ["cik", "fsds_name", "adsh", "form"], distinct="cik", order=["cik", "adsh"])
    f1 = filings.join(companies, "cik")
    funnel("... whose CIK has a companyfacts document", f1)
    failure("companyfacts_companies", "documents with no in-scope 10-K/10-Q in fsds_sub",
            companies.join(sub_ciks, "cik", "left_anti"), "companies",
            "companyfacts was subset to the CIKs with an in-scope 10-K/10-Q, so this should be 0.", ["cik", "name"])

    # ---- fsds_sub.instance -> Stooq ticker
    per_filing, company_tk, losers = derive_tickers(f1, stooq_tickers)
    failure("fsds_sub", "in-scope filings with no instance-file prefix", f1.filter(F.col("instance_ticker").isNull()),
            "filings", "fsds_sub.instance is empty or starts with a separator, so no ticker can be derived.",
            ["adsh", "cik", "instance"])
    nomatch_filings = f1.join(per_filing.select("adsh"), "adsh", "left_anti")
    breakdown("filings_by_instance_ticker_match", f1.join(per_filing.select("adsh", "ticker_match"), "adsh", "left")
              .withColumn("ticker_match", F.coalesce("ticker_match", F.lit("no Stooq match"))), "ticker_match")
    failure("fsds_sub", "ambiguous squashed matches (several Stooq tickers without '-' equal the prefix)",
            per_filing.filter(F.col("ticker_match") == "ambiguous"), "filings",
            "The prefix equals several Stooq tickers once '-' is removed (e.g. 'ABCD' = 'AB-CD' and 'ABC-D'); the "
            "alphabetically first is used.", ["adsh", "instance_ticker", "candidates", "ticker"])
    co_scope = companies.join(sub_ciks, "cik", "left_semi")
    latest_filing = first_per(f1, ["cik"], [F.desc("filed"), F.desc("adsh")]).select(
        "cik", F.col("fsds_name"), "instance", "instance_ticker")
    no_tk = (co_scope.join(per_filing.select("cik").distinct(), "cik", "left_anti").join(latest_filing, "cik")
             .withColumn("pattern", F.expr("""
        CASE WHEN instance_ticker IS NULL THEN 'no prefix'
             WHEN instance_ticker LIKE 'FORM%' OR instance_ticker IN ('10K', '10Q', 'Q1', 'Q2', 'Q3', 'FY')
               THEN 'generic file name (form10-k, form10q, ...)'
             WHEN instance_ticker RLIKE '[0-9]' THEN 'prefix contains digits (CIK- or filing-agent-based file name)'
             WHEN length(instance_ticker) > 5 THEN 'prefix longer than 5 letters (a name abbreviation, not a ticker)'
             ELSE 'ticker-like prefix not in Stooq (OTC/pink sheet, no listed common stock, delisted, or not the ticker)'
        END""")).persist())
    failure("companyfacts_companies", "companies whose instance prefixes match no Stooq ticker", no_tk, "companies",
            "The instance file name does not start with a listed ticker: many filers (or their filing agents) name the "
            "XBRL file after the form, the CIK or an abbreviation; companies without exchange-listed common stock "
            "(debt-only issuers, funds/LPs, OTC names that Stooq does not carry) have no Stooq ticker at all. With the "
            "EDGAR submissions API this coverage was higher (it lists tickers); see the breakdown by pattern.",
            ["cik", "fsds_name", "instance", "pattern"])
    breakdown("companies_without_ticker_by_instance_pattern", no_tk, "pattern")
    no_tk.unpersist()
    failure("companyfacts_companies", "companies whose derived ticker is claimed by another CIK (tie-break lost)",
            losers, "companies",
            "Several filers use the same prefix: a parent and its subsidiary/operating partnership (LUMN: Lumen, Qwest, "
            "Level 3; QSR Inc. and LP), successor registrants (new CIK after a merger), or an unrelated filer whose name "
            "abbreviation is someone's ticker (ALL: Allstate and Alliance Laundry). The CIK with the most filings naming "
            "the ticker keeps it, then the lowest CIK.", ["ticker", "cik", "winner_cik", "instance_ticker"],
            order=["ticker", "cik"])
    breakdown("companies_by_ticker_match", company_tk, "ticker_match")
    REPORT["breakdowns"]["companies_by_ticker_match_examples"] = [
        {"ticker_match": f"{r['instance_ticker']} -> {r['ticker']} (cik {r['cik']})", "count": 1}
        for r in company_tk.filter(F.col("ticker_match") != "exact").orderBy("ticker").limit(10).collect()]
    breakdown("companies_by_exchange", company_tk, "exchange")

    stooq_miss = (stooq_tickers.join(company_tk.select("ticker"), "ticker", "left_anti")
                  .withColumn("status", F.when(F.col("last_trade") < F.lit(WINDOW_START),
                                               f"stopped trading before the FSDS window ({WINDOW_START})")
                              .otherwise("traded during the FSDS window")))
    stooq_miss.persist()
    failure("stooq_prices", "Stooq tickers with no company", stooq_miss, "tickers",
            "No in-scope filer's instance prefix names this ticker: foreign private issuers (20-F/40-F, many ADRs), "
            "closed-end funds/trusts/SPACs without 10-K/10-Q, stocks delisted before the window, and companies whose "
            "instance file is not named after their ticker, plus preferred/second share lines (a company gets one ticker).",
            ["ticker", "exchange", "first_trade", "last_trade", "status"], order=["ticker"])
    breakdown("stooq_tickers_without_company_by_status", stooq_miss, "status")
    stooq_miss.unpersist()

    filings_t = f1.join(company_tk.select("cik", "ticker", "exchange", "ticker_match"), "cik").persist(
        StorageLevel.MEMORY_AND_DISK)
    funnel("... whose company has a derived Stooq ticker (filing_returns grain)", filings_t)
    failure("fsds_sub", "filings (with a companyfacts document) whose company has no Stooq ticker",
            f1.join(company_tk.select("cik"), "cik", "left_anti"), "filings",
            "Company-level buckets above: no instance prefix matches Stooq, or the ticker went to another CIK.",
            ["cik", "fsds_name", "adsh", "form", "instance"], distinct="cik", order=["cik", "adsh"])
    # Prefix of this filing differs from the company ticker (ticker change during the window, or a generic name).
    breakdown("filing_returns_instance_prefix_vs_company_ticker", filings_t.join(
        per_filing.select("adsh", F.col("ticker").alias("_own")), "adsh", "left").withColumn("prefix", F.expr("""
        CASE WHEN _own IS NULL THEN 'prefix of this filing matches no Stooq ticker (company ticker from another filing)'
             WHEN _own = ticker THEN 'same as the company ticker'
             ELSE 'a different Stooq ticker (ticker change; the most recent matching filing wins)' END""")), "prefix")

    # ---- cover-page shares (companyfacts) for each filing with a ticker
    fc = filings_t.select("adsh", "cik", "ticker").join(cover, ["cik", "adsh"], "left")
    failure("companyfacts_facts", "filings with no cover-page shares fact for their accn",
            fc.filter(F.col("n_values").isNull()), "filings",
            f"No {COVER['taxonomy']}:{COVER['tag']} ({COVER['unit']}) value with accn = adsh in the company's "
            "companyfacts: dual-class companies report the cover-page count per class (dimensional facts are not in "
            "companyfacts), some filers omit it, and filers whose fact was later re-filed under another accession. The "
            "FSDS share count is used instead (shares_source).", ["adsh", "cik", "ticker"], distinct="cik",
            order=["ticker", "adsh"])
    failure("companyfacts_facts", "conflicting cover-page share values excluded (same accn and date)",
            fc.filter(F.col("n_values") > 1), "filings",
            "Two different values for the same filing and date; treated as missing rather than picked.",
            ["adsh", "ticker", "cover_shares_date"])
    breakdown("filings_with_cover_shares_by_dates_reported", fc.filter(F.col("n_values").isNotNull()).withColumn(
        "dates", F.when(F.col("n_dates") > 1, "several dates (latest used)").otherwise("one date")), "dates")
    cover_ok = cover.filter("n_values = 1").select("cik", "adsh", "cover_shares", "cover_shares_date")

    # ---- financial facts and prices
    facts, facts_cached = load_facts(spark, filings_t)
    # Every company-level share-count fact of every filing (all periods, not only the current one): the split check
    # compares the same fact across filings. Checkpointed so it survives releasing the facts cache below.
    # Diluted EPS facts (|EPS| >= 0.05, so cent rounding cannot fake a ratio) count too, with the inverse ratio.
    share_facts = facts.filter((F.col("tag").isin(WASO_TAG, CSO_TAG) & (F.col("value") > 0))
                               | (F.col("tag").isin(EPS_TAGS) & (F.abs("value") >= 0.05))).localCheckpoint(eager=True)
    fin = financials(filings_t, facts)
    pts, pts_px = price_points(filings_t, prices)

    gap = F.lit(GAP)
    stale_base = F.col("_has_base") & (F.datediff("reaction_date", "d0") > gap)
    stale_day1 = F.col("d1").isNotNull() & (F.datediff("d1", "reaction_date") > gap)
    price_ok = F.col("_has_base") & ~stale_base & ~stale_day1

    def growth(cur, pri):
        return F.when(F.col(pri) > 0, (F.col(cur) - F.col(pri)) / F.col(pri))

    def direction(cur, pri):
        return F.signum(F.col(cur) - F.col(pri))

    def window_ok(h):
        """Calendar span base_price_date -> day-h date within the configured limit (no halt/gap inside the window)."""
        return F.datediff(F.col(f"d{h}"), F.col("d0")) <= WINDOW_MAX[h]

    rev_dir, ni_dir = direction("revenue_current", "revenue_prior_year"), direction("net_income_current", "net_income_prior_year")
    fsds_shares_raw = F.coalesce("_waso", "_cso")
    df = (filings_t.join(fin, "adsh", "left").join(pts.drop("ticker", "reaction_date"), "adsh", "left")
          .join(cover_ok, ["cik", "adsh"], "left")
          .withColumn("sic", F.col("fsds_sic"))
          .withColumn("sic_major_group", sic_major_group(F.col("sic")))
          # FSDS fallback share count of each filing (weighted-average diluted, else shares outstanding), scale-fixed
          .withColumn("_fsds_shares", fsds_shares_raw * shares_scale(fsds_shares_raw))
          .withColumn("_fsds_src", F.when(F.col("_waso").isNotNull(), SHARES_SRC[WASO_TAG])
                      .when(F.col("_cso").isNotNull(), SHARES_SRC[CSO_TAG]))
          .withColumn("cover_shares_scale_applied", F.when(F.col("cover_shares").isNotNull(),
                                                           shares_scale(F.col("cover_shares"), factors=COVER_SCALES)))
          .withColumn("shares_outstanding_as_filed", F.coalesce(F.col("cover_shares") * F.col("cover_shares_scale_applied"),
                                                                 F.col("_fsds_shares")))
          .withColumn("shares_source", F.when(F.col("cover_shares").isNotNull(), SHARES_SRC["cover"])
                      .otherwise(F.col("_fsds_src")))
          .withColumn("revenue_yoy_growth", growth("revenue_current", "revenue_prior_year"))
          .withColumn("net_income_yoy_change", F.col("net_income_current") - F.col("net_income_prior_year"))
          .withColumn("net_income_yoy_growth", growth("net_income_current", "net_income_prior_year"))
          .withColumn("growth_bucket", F.when(rev_dir.isNull() | ni_dir.isNull(), "insufficient_data")
                      .when((rev_dir > 0) & (ni_dir > 0), "both_up")
                      .when((rev_dir < 0) & (ni_dir < 0), "both_down").otherwise("mixed"))
          .withColumn("base_close", F.when(price_ok, F.col("c0")))
          .withColumn("base_price_date", F.when(price_ok, F.col("d0"))))
    for h in HORIZONS:
        df = df.withColumn(f"ret_{h}d", F.when(price_ok & F.col(f"c{h}").isNotNull() & window_ok(h),
                                               F.col(f"c{h}") / F.col("c0") - 1))
    # Materialize and cut the lineage: df is self-joined below (split check), and nesting cached plans makes Spark
    # build exponentially long plan strings (driver OOM). Then release the inputs only df needed.
    df = df.localCheckpoint(eager=True)
    for cached in (pts_px, facts_cached):
        cached.unpersist()

    # ---- acceptance timing (reaction date) breakdowns
    acc_hhmm = F.date_format("accepted", "HH:mm")
    breakdown("filing_returns_by_acceptance_time_et", df.withColumn("acceptance_time_et", F.expr(f"""
        CASE WHEN accepted IS NULL THEN 'accepted NULL (reaction date = filed)'
             WHEN date_format(accepted, 'HH:mm') >= '{MARKET_CLOSE}' THEN 'at/after the {MARKET_CLOSE} close (reaction = next day)'
             WHEN date_format(accepted, 'HH:mm') < '09:30' THEN 'before the 09:30 open (reaction = same day)'
             ELSE 'during market hours (reaction = same day)' END""")), "acceptance_time_et")
    breakdown("filing_returns_reaction_date_vs_filed", df.withColumn("reaction_vs_filed", F.expr("""
        CASE WHEN reaction_date = filed THEN 'reaction_date = filed'
             WHEN reaction_date > filed THEN 'reaction_date after filed (accepted after the close)'
             ELSE 'reaction_date before filed (EDGAR dated the filing a later business day, e.g. accepted after 17:30)' END""")),
              "reaction_vs_filed")

    # ---- price-side failures for filings that have a ticker
    failure("filing_returns", "no Stooq close before the reaction date", df.filter(~F.col("_has_base")), "filings",
            "Ticker's Stooq history starts on/after the filing (IPO, uplisting or ticker change during the window) "
            f"or the filing predates the price start date {CONFIG['scope']['price_start_date']}.",
            ["adsh", "ticker", "reaction_date"])
    failure("filing_returns", f"stale prices around the reaction date (> {GAP} calendar days)",
            df.filter(F.col("_has_base") & (stale_base | stale_day1)), "filings",
            "Trading halt, suspension, or gaps in the Stooq file around the filing; returns would span a much longer "
            "window than intended, so they are left NULL.", ["adsh", "ticker", "reaction_date", "d0", "d1"])
    for h in HORIZONS:
        failure("filing_returns", f"insufficient trading days for ret_{h}d", df.filter(price_ok & F.col(f"c{h}").isNull()),
                "filings", f"Fewer than {h} trading days between the reaction date and the end of the Stooq snapshot "
                f"({REPORT['inputs']['stooq_last_trade_date']}), or the stock stopped trading/was delisted.",
                ["adsh", "ticker", "reaction_date"])
    for h in HORIZONS:
        failure("filing_returns", f"return window too long for ret_{h}d (> {WINDOW_MAX[h]} calendar days, ret_{h}d NULL)",
                df.filter(price_ok & F.col(f"c{h}").isNotNull() & ~window_ok(h)), "filings",
                f"Trading halt or missing days inside the window: base_price_date to the day-{h} close spans more than "
                f"{WINDOW_MAX[h]} calendar days ([gold].return_window_max_days), so it is not a {h}-trading-day return.",
                ["adsh", "ticker", "d0", f"d{h}"])

    fin_reason = ("Banks, insurers and REITs report revenue under other tags (e.g. InterestAndDividendIncomeOperating, "
                  "Premiums earned, net interest income) or not at all; some filers use ProfitLoss instead of "
                  "NetIncomeLoss; foreign filers report in a non-USD currency (excluded); the value may only exist with a "
                  "dimension (segments) or a different period length.")
    failure("fsds_num", "filings missing current-period revenue", df.filter(F.col("revenue_current").isNull()),
            "filings", fin_reason, ["adsh", "ticker", "sic_major_group"])
    failure("fsds_num", "filings missing prior-year revenue (current present)",
            df.filter(F.col("revenue_current").isNotNull() & F.col("revenue_prior_year").isNull()), "filings",
            "New registrants/IPOs/spin-offs without a comparative period, fiscal-year changes (period length differs), "
            "or the prior value was tagged with the other revenue tag.", ["adsh", "ticker", "revenue_tag"])
    failure("fsds_num", "filings missing current-period net income", df.filter(F.col("net_income_current").isNull()),
            "filings", "Filers with noncontrolling interests or partnerships tag ProfitLoss / NetIncomeLossAvailableTo"
            "CommonStockholders / per-unit income instead of NetIncomeLoss; foreign filers report in a non-USD "
            "currency (excluded); or the value only exists with a dimension.", ["adsh", "ticker", "sic_major_group"])
    failure("fsds_num", "filings missing prior-year net income (current present)",
            df.filter(F.col("net_income_current").isNotNull() & F.col("net_income_prior_year").isNull()), "filings",
            "New registrants without comparatives, or a fiscal-year change.", ["adsh", "ticker"])
    breakdown("filings_missing_revenue_by_sic_division",
              df.filter(F.col("revenue_current").isNull()).withColumn("sic_division", sic_division(F.col("sic"))),
              "sic_division")
    breakdown("filing_returns_by_growth_bucket", df, "growth_bucket")

    # ---- company_valuation: latest in-scope 10-K per company (latest fiscal period, then latest filing)
    tenk = df.filter(F.col("form") == "10-K")
    only_10q = df.select("cik").distinct().join(tenk.select("cik").distinct(), "cik", "left_anti").join(
        df.groupBy("cik").agg(F.min("name").alias("name"), F.min("ticker").alias("ticker")), "cik")
    failure("company_valuation", "companies with a Stooq ticker but no 10-K in scope", only_10q, "companies",
            "Only 10-Qs in the four FSDS quarters: fiscal-year end/10-K filed outside the window, the 10-K was filed "
            "late or only as an amendment, or the company newly registered.", ["cik", "name", "ticker"])
    latest = first_per(tenk, ["cik"], [F.desc("period"), F.desc("filed"), F.desc("adsh")])

    # Split check. Stooq closes are split-adjusted to the snapshot date; the 10-K's EPS and share count are as
    # filed. A split after the 10-K makes later filings restate share counts retroactively, so:
    # (1) restated_fact: the same share-count fact (tag, ddate, qtrs; e.g. shares outstanding at the 10-K's fiscal
    #     year-end, repeated as a balance-sheet comparative in every later 10-Q) in the company's latest later filing
    #     that repeats one, divided by the 10-K's value. Exact: a split gives k, issuance or buybacks give 1. A
    #     re-reported diluted EPS fact (e.g. a prior-year quarter) gives 1/k; share counts are preferred.
    # (2) share_count_change (fallback, no common fact): the latest later filing's current share count / the 10-K's.
    #     Issuance and mergers also move it, so a match is only flagged unless [gold].split_fallback_restate.
    k_side = latest.select("cik", F.col("adsh").alias("_k_adsh"), F.col("filed").alias("_k_filed"))
    k_facts = k_side.join(share_facts.withColumnRenamed("adsh", "_k_adsh").withColumnRenamed("value", "_k_value"),
                          "_k_adsh")
    l_facts = df.select("cik", F.col("adsh").alias("_l_adsh"), F.col("filed").alias("_l_filed")).join(
        share_facts.withColumnRenamed("adsh", "_l_adsh").withColumnRenamed("value", "_l_value"), "_l_adsh")
    overlap = (k_facts.join(l_facts, ["cik", "tag", "ddate", "qtrs"])
               .filter(F.col("_l_filed") > F.col("_k_filed")))
    is_eps = F.col("tag").isin(EPS_TAGS)
    fact_ref = first_per(overlap, ["cik"], [F.desc("_l_filed"), F.desc("_l_adsh"), is_eps, F.desc(F.col("tag") == CSO_TAG),
                                            F.desc("ddate"), "tag", "qtrs"]).select(
        "cik", F.col("_l_adsh").alias("_fact_ref_adsh"), F.col("tag").alias("split_ref_tag"),
        F.when(is_eps, F.col("_k_value") / F.col("_l_value")).otherwise(F.col("_l_value") / F.col("_k_value"))
        .alias("_fact_ratio"))

    shares_all = df.select(
        "cik", "adsh", "filed",
        (F.coalesce("_waso", "_cso") * shares_scale(F.coalesce("_waso", "_cso"))).alias("_shares"))
    later = (shares_all.join(latest.select("cik", F.col("filed").alias("_k_filed")), "cik")
             .filter((F.col("filed") > F.col("_k_filed")) & (F.col("_shares") > 0)))
    count_ref = first_per(later, ["cik"], [F.desc("filed"), F.desc("adsh")]).select(
        "cik", F.col("adsh").alias("_cnt_ref_adsh"), F.col("_shares").alias("_ref_shares"))

    price_ok_v = F.col("d1").isNotNull() & (F.datediff("d1", "reaction_date") <= gap)
    pe = F.col("pe_ratio")
    v0 = (latest.join(fact_ref, "cik", "left").join(count_ref, "cik", "left")
          .withColumn("price_date", F.when(price_ok_v, F.col("d1")))
          .withColumn("price", F.when(price_ok_v, F.col("c1")))
          .withColumn("_shares_raw", F.coalesce("_waso", "_cso"))
          .withColumn("shares_scale_applied", shares_scale(F.col("_shares_raw")))
          .withColumn("diluted_shares_as_filed", F.col("_shares_raw") * F.col("shares_scale_applied"))
          .withColumn("eps_diluted_as_filed", F.col("eps_diluted"))
          .withColumn("split_check_method", F.when(F.col("_fact_ratio").isNotNull(), "restated_fact")
                      .when(F.col("_ref_shares").isNotNull() & (F.col("diluted_shares_as_filed") > 0), "share_count_change")
                      .otherwise("none"))
          .withColumn("split_ref_adsh", F.when(F.col("split_check_method") == "restated_fact", F.col("_fact_ref_adsh"))
                      .when(F.col("split_check_method") == "share_count_change", F.col("_cnt_ref_adsh")))
          .withColumn("split_share_ratio", F.when(F.col("split_check_method") == "restated_fact", F.col("_fact_ratio"))
                      .when(F.col("split_check_method") == "share_count_change",
                            F.col("_ref_shares") / F.col("diluted_shares_as_filed")))
          .localCheckpoint(eager=True))
    applied = (F.col("split_check_method") == "restated_fact") | (
        F.lit(SPLIT_FALLBACK_RESTATE) & (F.col("split_check_method") == "share_count_change"))
    v = (v0.join(split_factors(spark, v0.select("cik", "split_share_ratio")).withColumnRenamed("split_factor", "_match"),
                 "cik", "left")
         .withColumn("split_factor", F.when(applied, F.coalesce("_match", F.lit(1.0))).otherwise(F.lit(1.0)))
         .withColumn("split_suspected", F.col("split_factor") != 1)
         .withColumn("split_unconfirmed", F.col("_match").isNotNull() & ~applied)
         .withColumn("eps_diluted", F.col("eps_diluted_as_filed") / F.col("split_factor"))
         .withColumn("diluted_shares", F.col("diluted_shares_as_filed") * F.col("split_factor"))
         # Market cap: cover-page shares (companyfacts) for this 10-K's accn, else the FSDS count; the split
         # factor applies to whichever count is used (both are as of the 10-K, i.e. before the detected split).
         .withColumn("shares_outstanding", F.col("shares_outstanding_as_filed") * F.col("split_factor"))
         .withColumn("market_cap", F.col("price") * F.col("shares_outstanding"))
         .withColumn("size_bucket", size_bucket(F.col("market_cap")))
         .withColumn("pe_meaningful", F.col("eps_diluted") > 0)
         .withColumn("pe_ratio", F.when(F.col("eps_diluted") > 0, F.col("price") / F.col("eps_diluted")))
         .withColumn("ps_ratio", F.when(F.col("revenue_current") > 0, F.col("market_cap") / F.col("revenue_current")))
         .withColumn("pe_extreme", (pe < PE_MIN) | (pe > PE_MAX))
         .withColumn("ps_extreme", (F.col("ps_ratio") > PS_MAX) | (F.col("ps_ratio") < PS_MIN))
         .localCheckpoint(eager=True))
    company_valuation = v.select(
        "cik", F.coalesce("name", "fsds_name").alias("name"), "ticker", "exchange", "ticker_match",
        "sic", "sic_major_group", sic_division(F.col("sic")).alias("sic_division"), "adsh", "fy", "period", "filed",
        "accepted", "accepted_after_close", "reaction_date", "price_date", "price",
        "eps_diluted", "eps_diluted_as_filed", F.col("revenue_current").alias("revenue_annual"),
        F.col("net_income_current").alias("net_income_annual"), "diluted_shares", "diluted_shares_as_filed",
        "shares_scale_applied", "cover_shares", "cover_shares_date", "cover_shares_scale_applied",
        "shares_outstanding_as_filed", "shares_source",
        "shares_outstanding", "split_check_method", "split_ref_adsh", "split_ref_tag", "split_share_ratio",
        "split_factor", "split_suspected", "split_unconfirmed", "market_cap", "size_bucket", "pe_ratio", "pe_meaningful",
        "pe_extreme", "ps_ratio", "ps_extreme")
    write_gold(company_valuation, "company_valuation", "cik")

    # ---- filing_returns: market cap at filing = base close x the filing's shares (cover page, else FSDS). A split
    # detected after the company's latest 10-K also restates the shares of every filing filed up to that 10-K
    # (Stooq's base close is split-adjusted); filings after the 10-K are left as filed.
    splits = v.select("cik", F.col("filed").alias("_k_filed"), F.col("split_factor").alias("_k_split"))
    df = (df.join(splits, "cik", "left")
          .withColumn("shares_split_factor", F.when(F.col("filed") <= F.col("_k_filed"), F.col("_k_split"))
                      .otherwise(F.lit(1.0)))
          .withColumn("shares_outstanding", F.col("shares_outstanding_as_filed") * F.col("shares_split_factor"))
          .withColumn("market_cap_at_filing", F.col("base_close") * F.col("shares_outstanding"))
          .withColumn("size_bucket", size_bucket(F.col("market_cap_at_filing")))
          .localCheckpoint(eager=True))
    filing_returns = df.select(
        "adsh", "cik", F.coalesce("name", "fsds_name").alias("company_name"), "ticker", "exchange", "ticker_match",
        "instance_ticker", "sic", "sic_major_group", sic_division(F.col("sic")).alias("sic_division"),
        "form", "fy", "fp", "period", "filed", "accepted", "accepted_after_close", "reaction_date",
        "revenue_tag", "revenue_current", "revenue_prior_year",
        "revenue_yoy_growth", "net_income_current", "net_income_prior_year", "net_income_yoy_change",
        "net_income_yoy_growth", "growth_bucket", "base_price_date", "base_close",
        *[f"ret_{h}d" for h in HORIZONS], "cover_shares", "cover_shares_scale_applied", "shares_source",
        "shares_split_factor", "shares_outstanding",
        "market_cap_at_filing", "size_bucket")
    write_gold(filing_returns, "filing_returns", "adsh")
    funnel("... in gold.filing_returns with every return horizon populated",
           df.filter(reduce(lambda a, b: a & b, [F.col(f"ret_{h}d").isNotNull() for h in HORIZONS])))
    funnel("... and growth_bucket != insufficient_data (usable for Q1)",
           df.filter(F.col(f"ret_{HORIZONS[-1]}d").isNotNull() & (F.col("growth_bucket") != "insufficient_data")))

    failure("filing_returns", "no share count at all (size_bucket = unknown)",
            df.filter(F.col("shares_outstanding").isNull()), "filings",
            "Neither a cover-page shares fact for the accn (companyfacts) nor a company-level FSDS share count "
            "(often dual-class companies, which tag both per class).", ["adsh", "ticker"], distinct="cik")
    failure("filing_returns", "cover-page share count rescaled (x1000 / x1e6 reporting error)",
            df.filter(F.col("cover_shares_scale_applied") != 1), "filings",
            "Source XBRL error on the cover page: dei:EntityCommonStockSharesOutstanding reported 1,000x too large (or "
            "small); detected because cover shares x the filing's diluted EPS reproduce its net income only after "
            "rescaling (same rule as the FSDS share count). Rescaled; factor kept in cover_shares_scale_applied.",
            ["adsh", "ticker", "cover_shares", "cover_shares_scale_applied"], distinct="cik")
    breakdown("filing_returns_shares_source", df.fillna({"shares_source": "(none)"}), "shares_source")
    breakdown("filing_returns_size_bucket", df, "size_bucket")
    breakdown("filing_returns_usable_for_q1_by_size_bucket",
              df.filter(F.col(f"ret_{HORIZONS[-1]}d").isNotNull() & (F.col("growth_bucket") != "insufficient_data")),
              "size_bucket")

    failure("company_valuation", "no price on/near the 10-K reaction date", v.filter(F.col("price").isNull()), "companies",
            f"No Stooq close within {GAP} calendar days on/after the reaction date (halt, late listing, or gap in the file).",
            ["cik", "ticker", "reaction_date"])
    failure("company_valuation", "missing diluted EPS (pe_ratio NULL)", v.filter(F.col("eps_diluted").isNull()),
            "companies", "No company-level annual EarningsPerShareDiluted: LPs/trusts report per-unit amounts, some "
                         "filers report only basic EPS, or the value is dimensioned by share class.",
            ["cik", "ticker", "sic_major_group"])
    failure("company_valuation", "EPS <= 0 (pe_ratio NULL, pe_meaningful = false)",
            v.filter(F.col("eps_diluted") <= 0), "companies",
            "Loss-making year: a P/E is not meaningful for negative or zero earnings.", ["cik", "ticker", "eps_diluted"])
    failure("company_valuation", "missing share count (market_cap and ps_ratio NULL)",
            v.filter(F.col("shares_outstanding").isNull()), "companies",
            "No cover-page shares fact for the 10-K's accn in companyfacts, and neither the weighted-average diluted "
            "share count nor CommonStockSharesOutstanding tagged at company level in FSDS (dual-class companies report "
            "both per class).", ["cik", "ticker"])
    failure("company_valuation", "market cap from the FSDS share count (no cover-page shares fact)",
            v.filter(F.col("cover_shares").isNull() & F.col("shares_outstanding").isNotNull()), "companies",
            "No companyfacts cover-page fact for this 10-K's accn; the diluted (or period-end) FSDS count is used.",
            ["cik", "ticker", "shares_source"])
    failure("company_valuation", "missing or non-positive annual revenue (ps_ratio NULL)",
            v.filter(F.col("revenue_current").isNull() | (F.col("revenue_current") <= 0)), "companies",
            fin_reason, ["cik", "ticker", "sic_major_group"])
    failure("company_valuation", "split detected after the 10-K (EPS / split_factor, shares x split_factor)",
            v.filter("split_suspected"), "companies",
            "Stooq prices are split-adjusted to the snapshot date but the 10-K's EPS and share count are as filed. A "
            "later filing re-reports one of the 10-K's share-count facts (same tag and date) multiplied by a split "
            f"ratio (within {SPLIT_TOL:.0%} of k or 1/k, k in {[f'{k:g}' for k in SPLIT_FACTORS]}), so EPS and shares "
            "are restated before P/E, P/S and market cap. Mostly reverse splits by small caps.",
            ["ticker", "split_share_ratio", "split_factor", "adsh", "split_ref_adsh"], order=["ticker"])
    failure("company_valuation", "possible split, unconfirmed (fallback share-count change, not applied)"
            if not SPLIT_FALLBACK_RESTATE else "split from the fallback share-count change (applied)",
            v.filter(F.col("split_unconfirmed") | ((F.col("split_check_method") == "share_count_change")
                                                   & F.col("split_suspected"))),
            "companies",
            "No share-count fact in common with a later filing, but the latest later filing's share count differs from "
            "the 10-K's by about a split ratio. Share issuance, mergers and buybacks move this ratio too (where both "
            "tests apply, 76% of these matches were not splits), so it is "
            + ("flagged in split_unconfirmed only; EPS and shares are not restated." if not SPLIT_FALLBACK_RESTATE
               else "applied ([gold].split_fallback_restate = true)."),
            ["ticker", "split_share_ratio", "adsh", "split_ref_adsh"], order=["ticker"])
    failure("company_valuation", "no later filing to check for a split (split_factor = 1)",
            v.filter((F.col("split_check_method") == "none") & F.col("diluted_shares").isNotNull()), "companies",
            "The 10-K is the company's last in-scope filing (or later ones have no company-level share count), so a "
            "split after it cannot be detected.", ["cik", "ticker", "filed"])
    failure("company_valuation", f"pe_extreme flagged low (P/E < {PE_MIN:g})", v.filter(pe < PE_MIN), "companies",
            "Price below one year's EPS: usually a dividend/spin-off adjustment in Stooq's back-adjusted prices that the "
            "split check does not correct (e.g. a ~$0.83 price), an undetected split, or mis-scaled EPS. Kept and "
            "flagged so Athena views can exclude them.", ["cik", "ticker", "price", "eps_diluted", "pe_ratio"],
            order=["pe_ratio"])
    failure("company_valuation", f"pe_extreme flagged high (P/E > {PE_MAX:g})", v.filter(pe > PE_MAX), "companies",
            "Near-zero EPS, an undetected split, or mis-scaled XBRL. Kept and flagged so Athena views can exclude them.",
            ["cik", "ticker", "pe_ratio"], order=["ticker"])
    failure("company_valuation", f"ps_extreme flagged (P/S > {PS_MAX:g} or < {PS_MIN:g})",
            v.filter("ps_extreme"), "companies",
            "Pre-revenue biotech/tech, an undetected split or price adjustment, or share counts reported in thousands. "
            "Kept and flagged.", ["cik", "ticker", "ps_ratio"])
    failure("company_valuation", "share count rescaled (tagged in thousands/millions)",
            v.filter(F.col("shares_scale_applied") != 1), "companies",
            "Source XBRL error: the share count was tagged in thousands or millions, detected because shares x EPS "
            "matched net income only after rescaling. Rescaled, and the factor kept in shares_scale_applied.",
            ["cik", "ticker", "_shares_raw", "shares_scale_applied"])
    breakdown("company_valuation_shares_source", v.fillna({"shares_source": "(none)"}), "shares_source")
    breakdown("company_valuation_size_bucket", v, "size_bucket")
    ratio = F.col("shares_outstanding_as_filed") / F.col("diluted_shares_as_filed") - 1
    sv = v.filter((F.col("shares_source") == SHARES_SRC["cover"]) & (F.col("diluted_shares_as_filed") > 0))
    REPORT["breakdowns"]["company_valuation_cover_vs_fsds_diluted_shares"] = [
        {"cover-page shares (scale-fixed) vs FSDS diluted weighted average": k, "count": sv.filter(c).count()}
        for k, c in (("within 10%", F.abs(ratio) <= 0.1), ("10%-50% apart", (F.abs(ratio) > 0.1) & (F.abs(ratio) <= 0.5)),
                     ("more than 50% apart (share issuance after year-end, reverse splits, or a reporting error)",
                      F.abs(ratio) > 0.5))]
    breakdown("company_valuation_split_check_method", v, "split_check_method")
    breakdown("company_valuation_split_factor", v, "split_factor")
    for checkpointed in (v, v0, df):
        checkpointed.unpersist()


# ---------------------------------------------------------------- report


def fmt(v):
    return f"{v:,}" if isinstance(v, int) else str(v)


def write_report(seconds: float):
    REPORT["generated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    REPORT["runtime_seconds"] = round(seconds, 1)
    base = APP / GOLD["counts_file"]
    base.with_suffix(".json").write_text(json.dumps(REPORT, indent=2, default=str) + "\n")

    lines = ["# Step 5 Join Counts", "",
             f"Generated {REPORT['generated_at']} by `spark/jobs/gold.py` in {REPORT['runtime_seconds']} s. "
             "Every number here is computed by the job (rerun = refresh). Full detail with example keys: "
             "[step5_join_counts.json](step5_join_counts.json). Definitions: [step5_integration.md](step5_integration.md).",
             "", "## Inputs", "", "| Input | Value |", "|---|---|"]
    lines += [f"| {k.replace('_', ' ')} | {fmt(v)} |" for k, v in REPORT["inputs"].items()]
    lines += ["", "## Gold tables", "", "| Table | Rows | One row per |", "|---|---|---|"]
    lines += [f"| `{m['iceberg_table']}` | {m['rows']:,} | `{m['grain']}` |" for m in REPORT["gold_tables"].values()]
    lines += ["", "## Filing funnel (fsds_sub -> gold.filing_returns)", "", "| Step | Filings | Distinct CIKs |",
              "|---|---|---|"]
    lines += [f"| {s['step']} | {s['filings']:,} | {s['distinct_ciks']:,} |" for s in REPORT["funnel"]]
    lines += ["", "## Rows that fail to join (each side) and hypothesized reason", "",
              "| Side | Bucket | Count | Unit | Hypothesized reason | Examples |", "|---|---|---|---|---|---|"]
    for f in REPORT["join_failures"]:
        extra = "".join(f" ({v:,} distinct {k[9:]})" for k, v in f.items() if k.startswith("distinct_"))
        ex = "; ".join(", ".join(f"{v}" for v in e.values()) for e in f["examples"])
        lines.append(f"| `{f['side']}` | {f['bucket']} | {f['count']:,}{extra} | {f['unit']} | {f['reason']} | "
                     f"{ex.replace('|', '/')} |")
    for name, rows in REPORT["breakdowns"].items():
        if not rows:
            continue
        col = [k for k in rows[0] if k != "count"][0]
        lines += ["", f"### {name.replace('_', ' ').capitalize()}", "", f"| {col} | count |", "|---|---|"]
        lines += [f"| {r[col] if r[col] is not None else '(null)'} | {r['count']:,} |" for r in rows]
    base.with_suffix(".md").write_text("\n".join(lines) + "\n")


def main():
    t0 = time.monotonic()
    spark = spark_session("gold")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {GOLD_NS}")
    build(spark)
    write_report(time.monotonic() - t0)
    print(f"Gold complete in {time.monotonic() - t0:.0f}s; counts in {GOLD['counts_file']}.md")
    spark.stop()


if __name__ == "__main__":
    main()
