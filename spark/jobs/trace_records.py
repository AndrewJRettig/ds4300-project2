"""Step 6: trace configured records hop by hop: source system -> bronze (S3) -> silver -> gold.

For each [[validation.traces]] entry (an adsh) it shows the actual values at every hop:
  PostgreSQL fsds.sub / fsds.num / prices.daily and MongoDB edgar.companyfacts (raw values, as loaded)
  -> the bronze object key and raw row in s3://<bucket>/raw/...
  -> the typed/normalized silver rows
  -> the gold row(s)
and then recomputes the gold metrics (reaction date, revenue, net income, growth, returns, share-scale and split
checks, cover-page shares, market cap, size bucket, P/E, P/S) and the ticker derived from the instance file name
straight from the SOURCE values and compares them with the gold row.
Only the configured rule parameters (tags, units, thresholds) are shared with gold.py; the logic is reimplemented
here in plain Python over Postgres/Mongo rows. Writes docs/step6_traces.{md,json}.

Run standalone (spark-submit trace_records.py) or from validate.py. Needs PG_DSN and MONGO_URI.
"""

from __future__ import annotations

import json
import math
import os
import re
import time
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import psycopg
from pymongo import MongoClient
from pyspark.sql import functions as F

from common import APP, BUCKET, CATALOG, CONFIG, NAMESPACE as SILVER_NS, bronze_files, latest_bronze, spark_session

# Rule parameters shared with gold.py (config values and the tag -> unit map), not its logic.
from gold import (COVER, CSO_TAG, EPS_TAGS, EXCHANGE_BY_DIR, FORMS, INSTANT_TAGS as INSTANT, MARKET_CLOSE, NI_TAGS,
                  QTRS_BY_FORM, REVENUE_TAGS, SHARES_SRC, SHARES_TOL, SIC_MAJOR_GROUPS, SIZE_LARGE_MIN, SIZE_SMALL_MAX,
                  SPLIT_FACTORS, SPLIT_FALLBACK_RESTATE, SPLIT_TOL, UOM as GOLD_UOM, WASO_TAG, WINDOW_MAX)

VAL = CONFIG["validation"]
GOLD = CONFIG["gold"]
GOLD_NS = f"{CATALOG}.{GOLD['namespace']}"
# Allowed unit per tag, exactly as gold.py: FSDS stores per-share amounts (EPS) with uom 'USD', not 'USD/shares'.
UOM = {t: (u,) for t, u in GOLD_UOM.items()}
HORIZONS = sorted(GOLD["return_horizons"])
GAP, TOL = int(GOLD["max_price_gap_days"]), int(GOLD["prior_year_tolerance_days"])
PE_MIN, PE_MAX = float(GOLD["pe_min"]), float(GOLD["pe_max"])

SUB_SHOW = ["adsh", "cik", "name", "sic", "form", "period", "fy", "fp", "filed", "accepted", "instance", "source_quarter"]
NUM_SHOW = ["tag", "version", "ddate", "qtrs", "uom", "segments", "coreg", "value", "source_quarter"]
PX_SHOW = ["ticker", "date", "close", "source_file"]
CF_SHOW = ["end", "val", "accn", "fy", "fp", "form", "filed", "frame"]
SILVER_SUB = ["adsh", "cik", "cik_int", "name", "name_normalized", "sic", "form", "period", "fy", "fp", "filed",
              "accepted", "instance", "instance_ticker_raw", "instance_ticker", "source_quarter", "is_duplicate"]
SILVER_NUM = ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg", "value", "is_duplicate"]
SILVER_CO = ["cik", "cik_int", "entity_name", "entity_name_normalized", "taxonomy_count", "tag_count", "fact_count",
             "facts_in_scope", "is_duplicate"]
SILVER_CF = ["cik", "taxonomy", "tag", "unit", "period_start", "period_end", "val", "accn", "fy", "fp", "form", "filed",
             "frame", "is_duplicate"]
SILVER_PX = ["ticker", "ticker_raw", "trade_date", "close", "source_file"]


# ---------------------------------------------------------------- formatting

LABELS = {"role", "pick", "object"}  # columns added by the trace, not data values


def fmt(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, str):
        return f"'{v}'"
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, float):
        return f"{v:,.2f}" if abs(v) >= 1000 else f"{v:.6g}"
    if isinstance(v, Decimal):
        return f"{v:,}"
    if isinstance(v, int):
        return f"{v:,}" if abs(v) >= 10000 else str(v)
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(fmt(x) for x in v) + "]"
    return str(v)


def cell(v) -> str:
    return fmt(v).replace("|", "\\|")


def md_table(rows: list[dict], cols: list[str] | None = None) -> list[str]:
    if not rows:
        return ["_(no rows)_"]
    cols = cols or list(rows[0])
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    show = lambda c, v: v if c in LABELS and isinstance(v, str) else cell(v)
    out += ["| " + " | ".join(show(c, r.get(c)) for c in cols) + " |" for r in rows]
    return out


def md_kv(row: dict) -> list[str]:
    """One record as a two-column (field | value) table: wide rows stay readable on a slide."""
    return ["| field | value |", "|---|---|"] + [f"| `{k}` | {cell(v)} |" for k, v in row.items()]


def jsonable(v):
    if isinstance(v, dict):
        return {k: jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [jsonable(x) for x in v]
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


# ---------------------------------------------------------------- source-side recomputation


def d8(s: str) -> date:
    return datetime.strptime(s, "%Y%m%d").date()


def minus_year(d: date) -> date:
    return date(d.year - 1, d.month, min(d.day, monthrange(d.year - 1, d.month)[1]))


def blank(v) -> bool:
    return v is None or str(v).strip() == ""


def company_level(r: dict) -> bool:
    """Company-level fact with the unit gold expects for its tag and a value."""
    return (r["tag"] in UOM and r["uom"] in UOM[r["tag"]] and blank(r["segments"]) and blank(r["coreg"])
            and not blank(r["value"]))


def relevant_facts(num_rows: list[dict], period: date, form: str) -> tuple[list[dict], dict]:
    """Source fsds.num rows the gold job would use (company level, expected unit and period length,
    current period or prior year), tagged with their role; plus {(tag, role): value} after gold's rules
    (one distinct value per (tag, ddate, qtrs), conflicting duplicates dropped, prior year = closest date)."""
    q = QTRS_BY_FORM[form]
    prior_target = minus_year(period)
    shown, groups = [], {}
    for r in num_rows:
        tag = r["tag"]
        if not company_level(r):
            continue
        if int(r["qtrs"]) != (0 if tag in INSTANT else q):
            continue
        dd = d8(r["ddate"])
        if dd == period:
            role = "current"
        elif tag not in INSTANT and abs((dd - prior_target).days) <= TOL:
            role = "prior year"
        else:
            continue
        shown.append({"role": role, **{c: r[c] for c in NUM_SHOW}})
        groups.setdefault((tag, role, dd), set()).add(Decimal(r["value"].strip()))
    values = {}
    for (tag, role, dd), vals in sorted(groups.items(), key=lambda kv: abs((kv[0][2] - (period if kv[0][1] == "current" else prior_target)).days)):
        if len(vals) == 1 and (tag, role) not in values:
            values[(tag, role)] = float(next(iter(vals)))
    shown.sort(key=lambda r: (r["tag"], r["role"], r["ddate"], r["version"]))
    return shown, values


def fact_values(num_rows: list[dict]) -> dict:
    """{(tag, ddate 'YYYYMMDD', qtrs): {distinct values}} over company-level facts with the expected unit."""
    out = {}
    for r in num_rows:
        if company_level(r):
            out.setdefault((r["tag"], r["ddate"], int(r["qtrs"])), set()).add(Decimal(r["value"].strip()))
    return out


def reaction(accepted: str | None, filed: date) -> tuple[datetime | None, bool | None, date]:
    """Source `accepted` text ('2026-04-29 16:06:00.0', US Eastern wall-clock): (accepted, after the close?, reaction
    date). Before the close -> the acceptance date; at/after -> the next calendar day; no accepted -> filed."""
    if blank(accepted):
        return None, None, filed
    acc = datetime.strptime(accepted.strip()[:19], "%Y-%m-%d %H:%M:%S")
    after = acc.strftime("%H:%M") >= MARKET_CLOSE
    return acc, after, acc.date() + timedelta(days=1 if after else 0)


def norm_ticker(t: str | None) -> str | None:
    """Python version of silver's ticker normalization (upper/trim, strip '.US', '.' and '/' -> '-', 'JPM_D' -> 'JPM-PD')."""
    if t is None:
        return None
    t = re.sub(r"\.US$", "", t.strip().upper())
    t = re.sub(r"[./]", "-", t)
    t = re.sub(r"^([A-Z0-9]+)_([A-Z]?)$", r"\1-P\2", t)
    return t or None


TK_CFG = CONFIG["silver"]["instance_ticker"]


def instance_prefix(instance: str | None) -> str | None:
    """Python version of silver's instance_ticker: text before the first separator, uppercased, a trailing 8-digit
    date removed ('main20260331_10q_htm.xml' -> 'MAIN')."""
    if blank(instance):
        return None
    p = re.split("[" + re.escape(TK_CFG["separators"]) + "]", instance.strip(), maxsplit=1)[0].upper()
    if TK_CFG["strip_trailing_date"]:
        p = re.sub(r"^([A-Z]+)[0-9]{8}$", r"\1", p)
    return p or None


def match_stooq(prefix: str | None, stooq: set[str]) -> tuple[str | None, str | None]:
    """(ticker, how): exact Stooq ticker, else the unique (or alphabetically first) Stooq ticker equal to the prefix
    once its '-' are removed ('BFB' -> 'BF-B')."""
    if prefix is None:
        return None, None
    if prefix in stooq:
        return prefix, "exact"
    cands = sorted(t for t in stooq if t.replace("-", "") == prefix)
    return (cands[0], "squashed" if len(cands) == 1 else "ambiguous") if cands else (None, None)


def company_tickers(subs: list[dict], stooq: set[str], with_doc: set[str]) -> dict:
    """{cik10: (ticker, how, source adsh)} from source fsds.sub rows (in-scope forms, every company): the latest filing
    whose instance prefix matches Stooq; a ticker claimed by several companies goes to the one with the most filings
    naming it, then the lowest CIK. Only companies with a companyfacts document take part (as in gold)."""
    per = {}
    for r in subs:
        cik = f"{int(r['cik']):010d}"
        if cik not in with_doc:
            continue
        t, how = match_stooq(instance_prefix(r["instance"]), stooq)
        if t:
            per.setdefault(cik, []).append((r["filed"], r["adsh"], t, how))
    latest = {c: max(v) for c, v in per.items()}
    claims = {c: sum(1 for x in per[c] if x[2] == latest[c][2]) for c in latest}
    owner = {}
    for c in sorted(latest, key=lambda c: (-claims[c], int(c))):
        owner.setdefault(latest[c][2], c)
    return {c: (v[2], v[3], v[1]) for c, v in latest.items() if owner[v[2]] == c}


def cover_shares(doc: dict, adsh: str) -> tuple[float | None, str | None, list[dict]]:
    """Cover-page shares outstanding for this accession from the companyfacts document: values of
    facts.<taxonomy>.<tag>.units.<unit> with accn = adsh; the latest `end`; NULL if values at that date disagree."""
    vals = (((doc.get("facts") or {}).get(COVER["taxonomy"]) or {}).get(COVER["tag"]) or {}).get("units", {}).get(COVER["unit"], [])
    mine = [v for v in vals if v.get("accn") == adsh]
    if not mine:
        return None, None, []
    end = max(v["end"] for v in mine)
    at_end = {Decimal(str(v["val"])) for v in mine if v["end"] == end}
    return (float(next(iter(at_end))) if len(at_end) == 1 else None), end, mine


def size_bucket(mcap: float | None) -> str:
    if mcap is None:
        return "unknown"
    return "small" if mcap < SIZE_SMALL_MAX else "mid" if mcap < SIZE_LARGE_MIN else "large"


def major_group(sic) -> str | None:
    if blank(sic) or int(sic) == 0:
        return None
    g = int(sic) // 100
    return f"{g:02d} {SIC_MAJOR_GROUPS[g]}" if g in SIC_MAJOR_GROUPS else None


def shares_scale(shares: float | None, ni: float | None, eps: float | None, factors=(1e3, 1e6)) -> float:
    """1 or one of `factors`: the first that makes shares x EPS reproduce net income (within the tolerance)."""
    if shares is None or not ni or not eps:
        return 1.0
    fits = lambda k: abs(shares * k * eps / ni - 1) <= SHARES_TOL
    return next((k for k in (1.0, *factors) if fits(k)), 1.0)


def match_split(ratio: float | None) -> float | None:
    """The configured split factor k or 1/k closest to ratio, if within the relative tolerance."""
    if ratio is None or ratio <= 0:
        return None
    cands = [(abs(ratio / f - 1), f) for k in SPLIT_FACTORS for f in (float(k), 1.0 / k) if abs(ratio / f - 1) <= SPLIT_TOL]
    return min(cands)[1] if cands else None


def pick(tags: list[str], cur, pri) -> tuple[str | None, float | None, float | None]:
    """First tag (config order) with a current-period value; prior year from the same tag."""
    t = next((t for t in tags if cur(t) is not None), None)
    return (t, cur(t), pri(t)) if t else (None, None, None)


def price_picks(px_rows: list[dict], start: date) -> dict:
    """From the SOURCE price rows of one ticker: base = last close before the reaction date, day k = k-th trading
    day on/after it. One row per date (the alphabetically first source file if two raw files normalize alike)."""
    by_date = {}
    for r in sorted(px_rows, key=lambda r: (r["date"], r["source_file"])):
        if not blank(r["close"]) and float(r["close"]) > 0:
            by_date.setdefault(r["date"], r)
    rows = [by_date[d] for d in sorted(by_date)]
    before = [r for r in rows if d8(r["date"]) < start]
    after = [r for r in rows if d8(r["date"]) >= start]
    picks = {"base": before[-1] if before else None}
    for k in sorted(set([1] + HORIZONS)):
        picks[f"day {k}"] = after[k - 1] if len(after) >= k else None
    return picks


def split_check(sub: dict, own_num: list[dict], later: list[dict], later_num: list[dict],
                shares_as_filed: float | None) -> dict:
    """Split check from source rows. later = the company's in-scope filings filed after this 10-K (fsds.sub rows).
    (1) restated_fact: a share-count (or diluted EPS, inverse ratio) fact with the same (tag, ddate, qtrs) in this
    10-K and in the latest later filing that repeats one; (2) share_count_change fallback: the latest later filing's
    current share count (scale-fixed) / this 10-K's."""
    split_tags = {WASO_TAG, CSO_TAG, *EPS_TAGS}

    def usable(tag, v):
        return v > 0 if tag in (WASO_TAG, CSO_TAG) else abs(v) >= Decimal("0.05")

    own = {k: next(iter(v)) for k, v in fact_values(own_num).items() if len(v) == 1 and k[0] in split_tags
           and usable(k[0], next(iter(v)))}
    best = None
    for f in sorted(later, key=lambda r: (r["filed"], r["adsh"]), reverse=True):
        theirs = {k: next(iter(v)) for k, v in fact_values([r for r in later_num if r["adsh"] == f["adsh"]]).items()
                  if len(v) == 1 and k in own and usable(k[0], next(iter(v)))}
        if theirs:
            # Prefer share counts over EPS, CommonStockSharesOutstanding first, then the latest date.
            k = sorted(theirs, key=lambda k: (k[0] in EPS_TAGS, k[0] != CSO_TAG, [-ord(c) for c in k[1]], k[0], k[2]))[0]
            ratio = float(own[k] / theirs[k]) if k[0] in EPS_TAGS else float(theirs[k] / own[k])
            best = {"split_check_method": "restated_fact", "split_ref_adsh": f["adsh"], "split_ref_tag": k[0],
                    "split_share_ratio": ratio}
            break
    if best is None:
        for f in sorted(later, key=lambda r: (r["filed"], r["adsh"]), reverse=True):
            _, vals = relevant_facts([r for r in later_num if r["adsh"] == f["adsh"]], d8(f["period"]), f["form"])
            cur = lambda t: vals.get((t, "current"))
            sh = cur(WASO_TAG) if cur(WASO_TAG) is not None else cur(CSO_TAG)
            _, ni, _ = pick(NI_TAGS, cur, lambda t: None)
            _, eps, _ = pick(EPS_TAGS, cur, lambda t: None)
            if sh is not None and sh * shares_scale(sh, ni, eps) > 0:
                ratio = sh * shares_scale(sh, ni, eps) / shares_as_filed if shares_as_filed and shares_as_filed > 0 else None
                best = {"split_check_method": "share_count_change" if ratio else "none",
                        "split_ref_adsh": f["adsh"] if ratio else None, "split_ref_tag": None,
                        "split_share_ratio": ratio}
                break
    best = best or {"split_check_method": "none", "split_ref_adsh": None, "split_ref_tag": None,
                    "split_share_ratio": None}
    k = match_split(best["split_share_ratio"])
    applied = best["split_check_method"] == "restated_fact" or (
        SPLIT_FALLBACK_RESTATE and best["split_check_method"] == "share_count_change")
    best["split_factor"] = k if (applied and k) else 1.0
    best["split_unconfirmed"] = k is not None and not applied
    return best


def fsds_shares(facts: dict) -> tuple[float | None, str | None, float]:
    """The filing's FSDS share count (weighted-average diluted, else period-end outstanding) after the scale fix."""
    cur = lambda t: facts.get((t, "current"))
    raw, tag = (cur(WASO_TAG), WASO_TAG) if cur(WASO_TAG) is not None else (cur(CSO_TAG), CSO_TAG)
    _, ni, _ = pick(NI_TAGS, cur, lambda t: None)
    _, eps, _ = pick(EPS_TAGS, cur, lambda t: None)
    scale = shares_scale(raw, ni, eps)
    return (raw * scale if raw is not None else None), (SHARES_SRC[tag] if raw is not None else None), scale


def recompute(kind: str, sub: dict, facts: dict, picks: dict, split: dict | None = None,
              cover: float | None = None, shares_split: float = 1.0) -> dict:
    """Gold metrics recomputed from source values with the rules documented in step5_integration.md. cover = the
    filing's cover-page shares from the Mongo document; shares_split = the split factor that applies to this filing's
    share count (filing_returns: the company's latest-10-K split factor if filed on/before that 10-K)."""
    fsh, fsrc, _ = fsds_shares(facts)
    cur0 = lambda t: facts.get((t, "current"))
    cover_scale = (shares_scale(cover, pick(NI_TAGS, cur0, lambda t: None)[1], pick(EPS_TAGS, cur0, lambda t: None)[1],
                                (1e-3, 1e-6, 1e3, 1e6)) if cover is not None else None)
    shares_filed = cover * cover_scale if cover is not None else fsh
    shares_src = SHARES_SRC["cover"] if cover is not None else fsrc
    filed = d8(sub["filed"])
    acc, after_close, start = reaction(sub["accepted"], filed)
    cur = lambda t: facts.get((t, "current"))
    pri = lambda t: facts.get((t, "prior year"))
    rev_tag, rev_c, rev_p = pick(REVENUE_TAGS, cur, pri)
    _, ni_c, ni_p = pick(NI_TAGS, cur, pri)
    growth = lambda c, p: (c - p) / p if c is not None and p is not None and p > 0 else None
    base, d1 = picks["base"], picks["day 1"]
    close = lambda r: float(r["close"]) if r else None
    timing = {"accepted": acc, "accepted_after_close": after_close, "reaction_date": start}
    if kind == "filing_returns":
        ok = (base is not None and (start - d8(base["date"])).days <= GAP
              and (d1 is None or (d8(d1["date"]) - start).days <= GAP))
        out = {**timing, "revenue_tag": rev_tag, "revenue_current": rev_c, "revenue_prior_year": rev_p,
               "revenue_yoy_growth": growth(rev_c, rev_p), "net_income_current": ni_c,
               "net_income_prior_year": ni_p, "net_income_yoy_growth": growth(ni_c, ni_p),
               "base_price_date": d8(base["date"]) if ok else None, "base_close": close(base) if ok else None}
        for h in HORIZONS:
            ph = picks[f"day {h}"]
            in_window = ph is not None and ok and (d8(ph["date"]) - d8(base["date"])).days <= WINDOW_MAX[h]
            out[f"ret_{h}d"] = close(ph) / close(base) - 1 if in_window else None
        so = shares_filed * shares_split if shares_filed is not None else None
        mcap = close(base) * so if ok and so is not None else None
        out.update({"cover_shares": cover, "cover_shares_scale_applied": cover_scale, "shares_source": shares_src,
                    "shares_split_factor": shares_split,
                    "shares_outstanding": so, "market_cap_at_filing": mcap, "size_bucket": size_bucket(mcap)})
        return out
    ok = d1 is not None and (d8(d1["date"]) - start).days <= GAP
    price = close(d1) if ok else None
    _, eps_filed, _ = pick(EPS_TAGS, cur, pri)
    raw = cur(WASO_TAG) if cur(WASO_TAG) is not None else cur(CSO_TAG)
    scale = shares_scale(raw, ni_c, eps_filed)
    k = split["split_factor"]
    eps = eps_filed / k if eps_filed is not None else None
    diluted = raw * scale if raw is not None else None
    so = shares_filed * k if shares_filed is not None else None
    mcap = price * so if price is not None and so is not None else None
    pe = price / eps if price is not None and eps is not None and eps > 0 else None
    return {**timing, "price_date": d8(d1["date"]) if ok else None, "price": price,
            "eps_diluted_as_filed": eps_filed, "eps_diluted": eps, "revenue_annual": rev_c, "net_income_annual": ni_c,
            "shares_scale_applied": scale, "diluted_shares_as_filed": diluted, **split,
            "diluted_shares": diluted * k if diluted is not None else None, "cover_shares": cover,
            "cover_shares_scale_applied": cover_scale,
            "shares_outstanding_as_filed": shares_filed, "shares_source": shares_src, "shares_outstanding": so,
            "market_cap": mcap, "size_bucket": size_bucket(mcap),
            "pe_ratio": pe, "pe_extreme": None if pe is None else (pe < PE_MIN or pe > PE_MAX),
            "ps_ratio": mcap / rev_c if mcap is not None and rev_c is not None and rev_c > 0 else None}


def same(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int, float, Decimal)) and isinstance(b, (int, float, Decimal)):
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-12)
    return a == b


# ---------------------------------------------------------------- data access


def pg_query(conn, sql: str, params) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def rows(df, cols=None) -> list[dict]:
    return [r.asDict() for r in (df.select(*cols) if cols else df).collect()]


def s3_key(path: str) -> str:
    return "s3://" + path.split("://", 1)[1]


def bronze_parquet(spark, dataset: str):
    prefix, manifest = latest_bronze(spark, dataset)
    df = spark.read.parquet(*bronze_files(prefix, manifest)).withColumn("_object", F.input_file_name())
    return df, manifest


# ---------------------------------------------------------------- main trace


def run(spark) -> list[dict]:
    t0 = time.monotonic()
    specs = VAL["traces"]
    adshs = [t["adsh"] for t in specs]
    silver = lambda n: spark.table(f"{SILVER_NS}.{n}")
    gold = lambda n: spark.table(f"{GOLD_NS}.{n}")

    # Keys for every trace come from silver fsds_sub.
    s_sub = {r["adsh"]: r for r in rows(silver("fsds_sub").filter(F.col("adsh").isin(adshs)), SILVER_SUB)}
    missing = [a for a in adshs if a not in s_sub]
    if missing:
        raise RuntimeError(f"Traced adsh not in silver.fsds_sub: {missing} (update [[validation.traces]])")
    ciks = sorted({r["cik"] for r in s_sub.values()})
    g_fr = {r["adsh"]: r for r in rows(gold("filing_returns").filter(F.col("cik").isin(ciks)))}
    g_cv = {r["cik"]: r for r in rows(gold("company_valuation").filter(F.col("cik").isin(ciks)))}

    # Source systems. The ticker is derived here independently of gold: every in-scope fsds.sub filing's instance
    # prefix (Postgres) against the Stooq tickers with a positive close (Postgres), companies with a companyfacts
    # document (Mongo) only.
    with MongoClient(os.environ["MONGO_URI"]) as mongo:
        coll = mongo.edgar.companyfacts
        m_docs = {d["_id"]: d for d in coll.find({"_id": {"$in": ciks}})}
        with_doc = set(coll.distinct("_id"))
    with psycopg.connect(os.environ["PG_DSN"]) as conn:
        p_sub = {r["adsh"]: r for r in pg_query(conn, "SELECT * FROM fsds.sub WHERE adsh = ANY(%s)", (adshs,))}
        all_subs = pg_query(conn, "SELECT DISTINCT ON (adsh) adsh, cik, form, period, filed, instance FROM fsds.sub "
                                  "WHERE form = ANY(%s) ORDER BY adsh, source_quarter", (FORMS,))
        priced = pg_query(conn, "SELECT ticker, min(source_file) AS source_file FROM prices.daily GROUP BY ticker "
                                "HAVING bool_or(CASE WHEN close ~ '^[0-9]*[.]?[0-9]+$' THEN close::numeric > 0 ELSE false END)",
                          None)
        stooq_raw, stooq_file = {}, {}
        for r in priced:
            stooq_raw.setdefault(norm_ticker(r["ticker"]), []).append(r["ticker"])
            stooq_file.setdefault(norm_ticker(r["ticker"]), r["source_file"])
        own_tk = company_tickers(all_subs, set(stooq_raw), with_doc)
        raw_needed = sorted({rt for c in ciks if c in own_tk for rt in stooq_raw[own_tk[c][0]]})
        p_px = pg_query(conn, "SELECT * FROM prices.daily WHERE ticker = ANY(%s)", (raw_needed,))
        # The companies' in-scope filings with their facts (split check of each company's latest 10-K).
        src_ciks = sorted({p_sub[a]["cik"] for a in adshs})
        co_subs = [r for r in all_subs if r["cik"] in src_ciks]
        co_num = pg_query(conn, "SELECT * FROM fsds.num WHERE adsh = ANY(%s) AND tag = ANY(%s)",
                          ([r["adsh"] for r in co_subs], list(UOM)))
    p_num = [r for r in co_num if r["adsh"] in adshs]

    def latest_10k_split(src_cik: str) -> tuple[dict | None, dict | None]:
        """(the company's latest in-scope 10-K as a source row, its split check) from source rows only."""
        tenks = [r for r in co_subs if r["cik"] == src_cik and r["form"] == "10-K"]
        if not tenks:
            return None, None
        k = max(tenks, key=lambda r: (r["period"], r["filed"], r["adsh"]))
        own = [r for r in co_num if r["adsh"] == k["adsh"]]
        _, facts = relevant_facts(own, d8(k["period"]), "10-K")
        fsh, _, _ = fsds_shares(facts)
        later = [r for r in co_subs if r["cik"] == src_cik and r["filed"] > k["filed"]]
        return k, split_check(k, own, later, [r for r in co_num if r["adsh"] in {x["adsh"] for x in later}], fsh)

    # Silver lookups (one query per table for all traces).
    tickers = sorted({r["ticker"] for r in list(g_fr.values()) + list(g_cv.values())} | {v[0] for v in own_tk.values()
                                                                                          if v and v[0]})
    s_px = rows(silver("stooq_prices").filter(F.col("ticker").isin(tickers)), SILVER_PX)
    s_num = rows(silver("fsds_num").filter(F.col("adsh").isin(adshs) & F.col("tag").isin(list(UOM))), SILVER_NUM)
    s_co = {r["cik"]: r for r in rows(silver("companyfacts_companies").filter(F.col("cik").isin(ciks)), SILVER_CO)}
    s_cf = rows(silver("companyfacts_facts").filter(
        F.col("cik").isin(ciks) & (F.col("taxonomy") == COVER["taxonomy"]) & (F.col("tag") == COVER["tag"])
        & (F.col("unit") == COVER["unit"]) & F.col("accn").isin(adshs)), SILVER_CF)

    # Bronze: one scan per dataset, filtered to the traced keys.
    b_sub_df, b_sub_m = bronze_parquet(spark, "fsds_sub")
    b_sub = {r["adsh"]: r for r in rows(b_sub_df.filter(F.col("adsh").isin(adshs)))}
    b_num_df, b_num_m = bronze_parquet(spark, "fsds_num")
    b_num = rows(b_num_df.filter(F.col("adsh").isin(adshs) & F.col("tag").isin(list(UOM))))
    b_px_df, b_px_m = bronze_parquet(spark, "stooq_prices")
    b_px = rows(b_px_df.filter(F.col("ticker").isin(raw_needed)))
    cf_prefix, cf_m = latest_bronze(spark, "edgar_companyfacts")
    # Raw JSON lines, matched on the document's leading _id as written by extract_load.
    cf_lines = (spark.read.text(bronze_files(cf_prefix, cf_m)).withColumn("_object", F.input_file_name())
                .filter(F.col("value").rlike('^\\{"_id": ?"(' + "|".join(ciks) + ')"')).collect())
    b_docs = {}
    for line in cf_lines:
        doc = json.loads(line["value"])
        b_docs[doc["_id"]] = (doc, s3_key(line["_object"]), len(line["value"]))

    traces = []
    for spec in specs:
        adsh = spec["adsh"]
        ss = s_sub[adsh]
        cik, form = ss["cik"], ss["form"]
        fr, cv = g_fr.get(adsh), g_cv.get(cik)
        cv = cv if cv and cv["adsh"] == adsh else None
        target = {"filing_returns": fr, "company_valuation": cv}[spec["gold_table"]]
        ticker = (fr or cv or {}).get("ticker")
        own_ticker, own_how, own_src = own_tk.get(cik, (None, None, None))
        rts = stooq_raw.get(own_ticker, [])
        rt = ", ".join(rts) or None
        src_sub = p_sub[adsh]
        filed, period = d8(src_sub["filed"]), d8(src_sub["period"])
        _, _, start = reaction(src_sub["accepted"], filed)

        own_num = [r for r in p_num if r["adsh"] == adsh]
        num_shown, facts = relevant_facts(own_num, period, form)
        picks = price_picks([r for r in p_px if r["ticker"] in rts], start)
        pick_dates = {(r["ticker"], r["date"]): label for label, r in picks.items() if r}
        px_shown = [{"pick": pick_dates[(r["ticker"], r["date"])], **{c: r[c] for c in PX_SHOW}}
                    for r in sorted(p_px, key=lambda r: r["date"]) if (r["ticker"], r["date"]) in pick_dates]

        tenk, tenk_split = latest_10k_split(src_sub["cik"])
        split = tenk_split if form == "10-K" and tenk and tenk["adsh"] == adsh else None
        if form == "10-K" and split is None:  # a 10-K that is not the latest: split check of this one
            later = [r for r in co_subs if r["cik"] == src_sub["cik"] and r["filed"] > src_sub["filed"]]
            split = split_check(src_sub, own_num, later, [r for r in co_num if r["adsh"] in {x["adsh"] for x in later}],
                                fsds_shares(facts)[0])
        shares_split = (tenk_split["split_factor"] if tenk and src_sub["filed"] <= tenk["filed"] else 1.0)

        doc = m_docs.get(cik, {})
        cover, cover_end, cover_rows = cover_shares(doc, adsh)
        mongo_view = {"_id": doc.get("_id"), "cik": doc.get("cik"), "entityName": doc.get("entityName"),
                      "taxonomies": sorted((doc.get("facts") or {}).keys()),
                      "tags": sum(len(t) for t in (doc.get("facts") or {}).values()),
                      f"facts.{COVER['taxonomy']}.{COVER['tag']}.units.{COVER['unit']} values (all filings)": len(
                          (((doc.get("facts") or {}).get(COVER["taxonomy"]) or {}).get(COVER["tag"]) or {})
                          .get("units", {}).get(COVER["unit"], []))}
        cover_shown = [{c: v.get(c) for c in CF_SHOW} for v in sorted(cover_rows, key=lambda v: v["end"])]

        # Bronze: same rows as the source, located in S3; compare every column.
        bs = b_sub.get(adsh, {})
        sub_identical = {k: v for k, v in bs.items() if k != "_object"} == src_sub
        key_of = lambda r: tuple(r[c] or None for c in ("tag", "version", "ddate", "qtrs", "uom", "segments", "coreg"))
        b_num_t = [r for r in b_num if r["adsh"] == adsh]
        shown_keys = {key_of(r) for r in num_shown}
        b_num_shown = [{"object": s3_key(r["_object"]).rsplit("/", 1)[-1], **{c: r[c] for c in NUM_SHOW}}
                       for r in sorted(b_num_t, key=lambda r: (r["tag"], r["ddate"], r["version"])) if key_of(r) in shown_keys]
        num_identical = (sorted(json.dumps({k: v for k, v in r.items() if k != "_object"}, sort_keys=True) for r in b_num_t)
                         == sorted(json.dumps(r, sort_keys=True) for r in p_num if r["adsh"] == adsh))
        b_px_t = [r for r in b_px if r["ticker"] in rts]
        b_px_shown = [{"pick": pick_dates[(r["ticker"], r["date"])], "object": s3_key(r["_object"]).rsplit("/", 1)[-1],
                       **{c: r[c] for c in PX_SHOW}} for r in sorted(b_px_t, key=lambda r: r["date"])
                      if (r["ticker"], r["date"]) in pick_dates]
        px_identical = (sorted(json.dumps({k: v for k, v in r.items() if k != "_object"}, sort_keys=True) for r in b_px_t)
                        == sorted(json.dumps(r, sort_keys=True) for r in p_px if r["ticker"] in rts))
        bdoc, bdoc_key, bdoc_len = b_docs.get(cik, ({}, None, 0))
        doc_identical = bool(bdoc) and bdoc == json.loads(json.dumps(doc, default=str))
        b_cover, _, _ = cover_shares(bdoc, adsh)

        # Silver rows for this trace.
        sv_num = sorted((r for r in s_num if r["adsh"] == adsh and r["segments"] is None and r["coreg"] is None
                         and key_of({**r, "ddate": r["ddate"].strftime("%Y%m%d"), "qtrs": str(r["qtrs"])}) in shown_keys),
                        key=lambda r: (r["tag"], r["ddate"], r["version"]))
        pick_iso = {d8(d): label for (_, d), label in pick_dates.items()}
        sv_px = [{"pick": pick_iso[r["trade_date"]], **r} for r in sorted(s_px, key=lambda r: r["trade_date"])
                 if r["ticker"] == own_ticker and r["trade_date"] in pick_iso]
        sv_cf = sorted((r for r in s_cf if r["cik"] == cik and r["accn"] == adsh), key=lambda r: r["period_end"])

        # What changed along the way (key fields).
        co = s_co.get(cik, {})
        prefix = instance_prefix(src_sub["instance"])
        exchange = next((v for d, v in EXCHANGE_BY_DIR.items() if f"/{d}/" in (stooq_file.get(own_ticker) or "")), None)
        changes = [
            {"field": "CIK", "source": f"fsds.sub.cik = {fmt(src_sub['cik'])}; Mongo _id = {fmt(doc.get('_id'))}, "
                                       f"JSON cik = {fmt(doc.get('cik'))}",
             "bronze": f"{fmt(bs.get('cik'))}; JSON line _id {fmt(bdoc.get('_id'))}",
             "silver": f"fsds_sub.cik = {fmt(ss['cik'])} (cik_int = {ss['cik_int']}); companyfacts_companies.cik = "
                       f"{fmt(co.get('cik'))}", "gold": fmt((target or {}).get("cik"))},
            {"field": "Company name", "source": f"FSDS {fmt(src_sub['name'])}; companyfacts entityName {fmt(doc.get('entityName'))}",
             "bronze": fmt(bs.get("name")), "silver": f"entity_name_normalized = {fmt(co.get('entity_name_normalized'))}",
             "gold": fmt((target or {}).get("company_name", (target or {}).get("name")))},
            {"field": "Ticker", "source": f"fsds.sub.instance {fmt(src_sub['instance'])}; prices.daily {fmt(rt)}",
             "bronze": f"instance {fmt(bs.get('instance'))}; Stooq {fmt(rt)}",
             "silver": f"instance_ticker_raw {fmt(ss['instance_ticker_raw'])} -> instance_ticker {fmt(ss['instance_ticker'])}; "
                       f"Stooq ticker {fmt(own_ticker)}",
             "gold": f"{fmt(ticker)} (ticker_match {fmt((target or {}).get('ticker_match'))}, exchange "
                     f"{fmt((target or {}).get('exchange'))} from Stooq folder)"},
            {"field": "Cover-page shares", "source": f"Mongo facts.{COVER['taxonomy']}.{COVER['tag']} with accn = adsh: "
                                                     f"{fmt(cover)} (end {fmt(cover_end)}, {len(cover_rows)} value(s))",
             "bronze": f"same value in the JSON line: {fmt(b_cover)}",
             "silver": f"companyfacts_facts.val = {fmt([r['val'] for r in sv_cf])} (decimal)",
             "gold": f"cover_shares {fmt((target or {}).get('cover_shares'))}; shares_source "
                     f"{fmt((target or {}).get('shares_source'))}"},
            {"field": "Form", "source": fmt(src_sub["form"]), "bronze": fmt(bs.get("form")), "silver": fmt(form),
             "gold": fmt((fr or {}).get("form"))},
            {"field": "Period", "source": fmt(src_sub["period"]) + " (text)", "bronze": fmt(bs.get("period")),
             "silver": fmt(ss["period"]) + " (DATE)", "gold": fmt((target or {}).get("period"))},
            {"field": "Filed", "source": fmt(src_sub["filed"]) + " (text)", "bronze": fmt(bs.get("filed")),
             "silver": fmt(ss["filed"]) + " (DATE)", "gold": fmt((target or {}).get("filed"))},
            {"field": "Accepted (ET wall-clock)", "source": fmt(src_sub["accepted"]) + " (text)",
             "bronze": fmt(bs.get("accepted")), "silver": fmt(ss["accepted"]) + " (TIMESTAMP, digits unchanged)",
             "gold": f"{fmt((target or {}).get('accepted'))} (TIMESTAMP_NTZ); after the {MARKET_CLOSE} close: "
                     f"{fmt((target or {}).get('accepted_after_close'))}; reaction_date "
                     f"{fmt((target or {}).get('reaction_date'))}"},
            {"field": "SIC", "source": f"FSDS {fmt(src_sub['sic'])} (text)", "bronze": fmt(bs.get("sic")),
             "silver": f"sic = {fmt(ss['sic'])} (int)",
             "gold": f"{fmt((target or {}).get('sic'))}, {fmt((target or {}).get('sic_major_group'))}, "
                     f"{fmt((target or {}).get('sic_division'))}"},
        ]

        # Recompute gold metrics from SOURCE values and compare.
        checks = []
        derived = {"ticker": own_ticker, "ticker_match": own_how, "exchange": exchange,
                   "sic_major_group": major_group(src_sub["sic"])}
        for kind, grow in (("filing_returns", fr), ("company_valuation", cv)):
            if grow is None:
                continue
            fields = dict(derived)
            if kind == "filing_returns":
                fields["instance_ticker"] = prefix
            fields.update(recompute(kind, src_sub, facts, picks, split, cover,
                                    shares_split if kind == "filing_returns" else 1.0))
            for field, val in fields.items():
                checks.append({"gold_table": kind, "field": field, "from_source": val, "gold": grow.get(field),
                               "match": same(val, grow.get(field))})

        problems = []
        if target is None:
            problems.append(f"no row in gold.{spec['gold_table']} for this filing")
        for ok, what in ((sub_identical, "fsds_sub"), (num_identical, "fsds_num"), (px_identical, "stooq_prices"),
                         (doc_identical, "edgar_companyfacts")):
            if not ok:
                problems.append(f"bronze {what} differs from source")
        problems += [f"{c['gold_table']}.{c['field']}: source gives {fmt(c['from_source'])}, gold has {fmt(c['gold'])}"
                     for c in checks if not c["match"]]

        traces.append({
            "label": spec.get("label", adsh), "why": spec.get("why", ""), "adsh": adsh, "cik": cik, "ticker": ticker,
            "form": form, "gold_table": spec["gold_table"], "status": "FAIL" if problems else "PASS", "problems": problems,
            "ticker_derivation": {"instance": src_sub["instance"], "prefix": prefix, "ticker": own_ticker, "match": own_how,
                                  "company_ticker_from_adsh": own_src, "stooq_raw": rt},
            "split_for_shares": {"latest_10k": tenk["adsh"] if tenk else None,
                                 "latest_10k_split_factor": tenk_split["split_factor"] if tenk_split else None,
                                 "applies_to_this_filing": shares_split},
            "source": {"postgres_fsds_sub": {c: src_sub[c] for c in SUB_SHOW}, "postgres_fsds_num": num_shown,
                       "mongo_edgar_companyfacts": mongo_view, "mongo_cover_shares": cover_shown,
                       "postgres_prices_daily": px_shown},
            "bronze": {
                "fsds_sub": {"object": s3_key(bs["_object"]) if bs else None, "row": {c: bs.get(c) for c in SUB_SHOW},
                             "identical_to_source_all_columns": sub_identical, "load_date": b_sub_m["load_date"]},
                "fsds_num": {"rows": b_num_shown, "rows_for_adsh_and_tags": len(b_num_t),
                             "identical_to_source": num_identical, "load_date": b_num_m["load_date"]},
                "edgar_companyfacts": {"object": bdoc_key, "line_chars": bdoc_len,
                                       "identical_to_source_document": doc_identical, "cover_shares": b_cover,
                                       "load_date": cf_m["load_date"]},
                "stooq_prices": {"rows": b_px_shown, "rows_for_ticker": len(b_px_t), "identical_to_source": px_identical,
                                 "load_date": b_px_m["load_date"]},
            },
            "silver": {"fsds_sub": ss, "fsds_num": sv_num, "companyfacts_companies": co, "companyfacts_facts": sv_cf,
                       "stooq_prices": sv_px},
            "gold": {"filing_returns": fr, "company_valuation": cv},
            "changes": changes, "recomputed": checks,
        })
    write(traces, time.monotonic() - t0)
    return traces


def write(traces: list[dict], seconds: float):
    base = APP / VAL["traces_file"]
    gen = datetime.now(timezone.utc).isoformat(timespec="seconds")
    base.with_suffix(".json").write_text(json.dumps(jsonable({"generated_at": gen, "seconds": round(seconds, 1),
                                                              "traces": traces}), indent=2) + "\n")
    L = ["# Step 6 Record Traces", "",
         f"Generated {gen} by `spark/jobs/trace_records.py` (run by the `validate` service) in {seconds:.0f} s. Records are "
         "chosen in `[[validation.traces]]` in `config/pipeline.toml`; every value below is read live from that hop. "
         "Strings are shown in quotes, NULL as NULL. Full detail: [step6_traces.json](step6_traces.json).", "",
         "| # | Record | adsh | cik | ticker | Gold table | Source -> gold recomputation |", "|---|---|---|---|---|---|---|"]
    for n, t in enumerate(traces, 1):
        ok = sum(c["match"] for c in t["recomputed"])
        L.append(f"| {n} | {t['label']} | `{t['adsh']}` | `{t['cik']}` | `{t['ticker']}` | `gold.{t['gold_table']}` | "
                 f"{'PASS' if t['status'] == 'PASS' else 'FAIL'} {ok}/{len(t['recomputed'])} fields match |")
    for n, t in enumerate(traces, 1):
        s, b, sv, g = t["source"], t["bronze"], t["silver"], t["gold"]
        L += ["", "---", "", f"## Trace {n}: {t['label']}", "", t["why"], "",
              f"adsh `{t['adsh']}`, cik `{t['cik']}`, ticker `{t['ticker']}`, form {t['form']}, target `gold.{t['gold_table']}`"]
        if t["problems"]:
            L += ["", "**Problems:**", ""] + [f"- {p}" for p in t["problems"]]
        L += ["", "### Hop 1: source systems (raw text as loaded by bootstrap)", "",
              "**PostgreSQL `fsds.sub`** (selected columns)", ""] + md_kv(s["postgres_fsds_sub"])
        L += ["", "**PostgreSQL `fsds.num`**: company-level facts for the configured tags, current period and prior year", ""]
        L += md_table(s["postgres_fsds_num"], ["role"] + NUM_SHOW)
        L += ["", f"**MongoDB `edgar.companyfacts`** document `_id = {t['cik']}` (top-level fields and sizes)", ""]
        L += md_kv(s["mongo_edgar_companyfacts"])
        L += ["", f"Cover-page shares in that document: `facts.{COVER['taxonomy']}.{COVER['tag']}.units.{COVER['unit']}[]` "
              f"elements with `accn = '{t['adsh']}'` (gold uses the latest `end`)", ""]
        L += md_table(s["mongo_cover_shares"], CF_SHOW)
        td = t["ticker_derivation"]
        L += ["", f"**Ticker from the instance file name**: `{td['instance']}` -> prefix `{td['prefix']}` -> Stooq "
              f"`{td['ticker']}` ({td['match']} match; raw Stooq ticker {td['stooq_raw']}). The company's ticker comes "
              f"from its latest in-scope filing whose prefix matches Stooq: `{td['company_ticker_from_adsh']}`."]
        L += ["", "**PostgreSQL `prices.daily`**: the closes the gold job uses (base = last close before the reaction "
              f"date, day k = k-th trading day on/after it; reaction date = acceptance date, or the next day if accepted "
              f"at/after {MARKET_CLOSE} ET)", ""] + md_table(s["postgres_prices_daily"], ["pick"] + PX_SHOW)
        L += ["", "### Hop 2: bronze (raw files in S3)", "",
              f"- `fsds_sub`: `{b['fsds_sub']['object']}`, identical to source in all columns: "
              f"{'yes' if b['fsds_sub']['identical_to_source_all_columns'] else 'no'}",
              f"- `fsds_num`: {b['fsds_num']['rows_for_adsh_and_tags']} rows for this adsh/tags, identical to source: "
              f"{'yes' if b['fsds_num']['identical_to_source'] else 'no'}",
              f"- `edgar_companyfacts`: `{b['edgar_companyfacts']['object']}` (one JSON line of "
              f"{b['edgar_companyfacts']['line_chars']:,} characters), document identical to Mongo: "
              f"{'yes' if b['edgar_companyfacts']['identical_to_source_document'] else 'no'}; cover-page shares for this accn "
              f"in the line: {fmt(b['edgar_companyfacts']['cover_shares'])}",
              f"- `stooq_prices`: {b['stooq_prices']['rows_for_ticker']} rows for `{s['postgres_prices_daily'][0]['ticker'] if s['postgres_prices_daily'] else None}`, "
              f"identical to source: {'yes' if b['stooq_prices']['identical_to_source'] else 'no'}", "",
              "Bronze `fsds_sub` row (every column is still a string):", ""] + md_kv(b["fsds_sub"]["row"])
        L += ["", "Bronze `fsds_num` rows:", ""] + md_table(b["fsds_num"]["rows"], ["object"] + NUM_SHOW)
        L += ["", "Bronze `stooq_prices` rows:", ""] + md_table(b["stooq_prices"]["rows"], ["pick", "object"] + PX_SHOW)
        L += ["", "### Hop 3: silver (typed and normalized Iceberg tables)", "", f"**`silver.fsds_sub`**", ""] + md_kv(sv["fsds_sub"])
        L += ["", "**`silver.fsds_num`** (segments/coreg NULL = company level; `ddate` DATE, `value` decimal)", ""]
        L += md_table(sv["fsds_num"], SILVER_NUM)
        L += ["", "**`silver.companyfacts_companies`**", ""] + md_kv(sv["companyfacts_companies"])
        L += ["", f"**`silver.companyfacts_facts`** rows for `{COVER['taxonomy']}:{COVER['tag']}` with `accn = adsh` "
              "(exploded from facts -> taxonomy -> tag -> units -> values[]; dates typed, `val` decimal)", ""]
        L += md_table(sv["companyfacts_facts"], SILVER_CF)
        sp = t["split_for_shares"]
        L += ["", f"Split factor for share counts: the company's latest in-scope 10-K `{sp['latest_10k']}` has "
              f"split_factor {fmt(sp['latest_10k_split_factor'])}; applied to this filing's share count: "
              f"{fmt(sp['applies_to_this_filing'])}."]
        L += ["", "**`silver.stooq_prices`**", ""] + md_table(sv["stooq_prices"], ["pick"] + SILVER_PX)
        L += ["", "### Hop 4: gold"]
        for name in ("filing_returns", "company_valuation"):
            if g[name]:
                L += ["", f"**`gold.{name}`**", ""] + md_kv(g[name])
        L += ["", "### What changed along the way", ""] + [
            "| Field | Source | Bronze | Silver | Gold |", "|---|---|---|---|---|"]
        L += [f"| {c['field']} | {c['source']} | {c['bronze']} | {c['silver']} | {c['gold']} |".replace("\n", " ")
              for c in t["changes"]]
        L += ["", "### Gold values recomputed by hand from the source rows above", "",
              "| Gold table | Field | From source values | Gold | Match |", "|---|---|---|---|---|"]
        L += [f"| `{c['gold_table']}` | `{c['field']}` | {cell(c['from_source'])} | {cell(c['gold'])} | "
              f"{'yes' if c['match'] else 'no'} |" for c in t["recomputed"]]
    base.with_suffix(".md").write_text("\n".join(L) + "\n")


if __name__ == "__main__":
    spark = spark_session("trace")
    result = run(spark)
    spark.stop()
    raise SystemExit(1 if any(t["status"] != "PASS" for t in result) else 0)
