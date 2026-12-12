"""Load data/seed/ into the source systems and record baseline counts.

  FSDS sub/num  -> Postgres fsds.sub, fsds.num   (COPY, streamed from the zips)
  Stooq prices  -> Postgres prices.daily         (stock files only, date >= price_start_date)
  companyfacts  -> MongoDB edgar.companyfacts    (one document per company, _id = 10-digit CIK from the file name,
                                                  streamed member by member from companyfacts.zip)

Idempotent: Postgres loads are logged in meta.load_log and skipped on rerun; Mongo documents are upserted by _id
(and the load is skipped when the collection already holds one document per zip member). Each Postgres file loads
in one transaction, so a crash never leaves a half-loaded file behind. The collection of the earlier design
(edgar.submissions) is dropped.
"""

import json
import os
import re
import time
import tomllib
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from psycopg import sql
from pymongo import MongoClient, ReplaceOne
from bson.decimal128 import Decimal128
from pymongo.errors import AutoReconnect, OperationFailure

APP = Path(__file__).resolve().parent
CONFIG = tomllib.loads((APP / "config" / "pipeline.toml").read_text())
SEED = Path(os.environ.get("SEED_DIR", "/seed"))
DOCS = APP / "docs"

PG_DSN = os.environ["PG_DSN"]
MONGO_URI = os.environ["MONGO_URI"]

# Tab-delimited; values containing tabs (e.g. some `segments`) are wrapped in double quotes.
FSDS_COPY = """COPY fsds.{table} ({cols}) FROM STDIN WITH (FORMAT csv, DELIMITER E'\\t', QUOTE '"', HEADER MATCH)"""
STOOQ_COPY = "COPY prices.daily (ticker, per, date, time, open, high, low, close, vol, openint, source_file) FROM STDIN WITH (FORMAT csv)"
FSDS_COLS = {
    "sub": "adsh cik name sic countryba stprba cityba zipba bas1 bas2 baph countryma stprma cityma zipma "
           "mas1 mas2 countryinc stprinc ein former changed afs wksi fye form period fy fp filed accepted "
           "prevrpt detail instance nciks aciks".split(),
    "num": "adsh tag version ddate qtrs uom segments coreg value footnote".split(),
}


def already_loaded(cur, dataset: str, source_file: str) -> bool:
    cur.execute("SELECT 1 FROM meta.load_log WHERE dataset = %s AND source_file = %s", (dataset, source_file))
    return cur.fetchone() is not None


def log_load(cur, dataset, source_file, file_bytes, file_rows, loaded_rows, rejected_rows=0, filtered_rows=0):
    """file_rows = every data line in the seed file; it must equal loaded + rejected (malformed) + filtered
    (out of scope). Raises, rolling back the file's transaction, if any line is unaccounted for."""
    if file_rows != loaded_rows + rejected_rows + filtered_rows:
        raise RuntimeError(f"{dataset}/{source_file}: file has {file_rows:,} rows but {loaded_rows:,} loaded + "
                           f"{rejected_rows:,} rejected + {filtered_rows:,} filtered")
    cur.execute("INSERT INTO meta.load_log (dataset, source_file, file_bytes, file_rows, loaded_rows, rejected_rows, "
                "filtered_rows) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (dataset, source_file, file_bytes, file_rows, loaded_rows, rejected_rows, filtered_rows))


def load_fsds(conn):
    for quarter in CONFIG["scope"]["fsds_quarters"]:
        zpath = SEED / "fsds" / f"{quarter}.zip"
        with zipfile.ZipFile(zpath) as zf:
            for table, cols in FSDS_COLS.items():
                dataset, source_file = f"fsds.{table}", f"{quarter}/{table}.txt"
                with conn.transaction(), conn.cursor() as cur:
                    if already_loaded(cur, dataset, source_file):
                        print(f"  skip {dataset} {quarter} (already loaded)")
                        continue
                    # Stamp every copied row with its quarter via a column default.
                    cur.execute(sql.SQL("ALTER TABLE fsds.{} ALTER COLUMN source_quarter SET DEFAULT {}")
                                .format(sql.Identifier(table), sql.Literal(quarter)))
                    newlines, last = 0, b"\n"
                    copy_sql = FSDS_COPY.format(table=table, cols=", ".join(cols))
                    with cur.copy(copy_sql) as cp, zf.open(f"{table}.txt") as f:
                        while chunk := f.read(1 << 20):
                            newlines += chunk.count(b"\n")
                            last = chunk[-1:]
                            cp.write(chunk)
                    loaded = cur.rowcount
                    cur.execute(sql.SQL("ALTER TABLE fsds.{} ALTER COLUMN source_quarter DROP DEFAULT")
                                .format(sql.Identifier(table)))
                    lines = newlines + (last != b"\n")  # count a final line with no trailing newline
                    log_load(cur, dataset, source_file, zf.getinfo(f"{table}.txt").file_size, lines - 1, loaded)
                    print(f"  loaded {dataset} {quarter}: {loaded:,} rows")


def load_stooq(conn):
    cfg = CONFIG["sources"]["stooq"]
    zpath = SEED / "stooq" / cfg["archive"]
    start = CONFIG["scope"]["price_start_date"].replace("-", "").encode()
    with conn.transaction(), conn.cursor() as cur:
        if already_loaded(cur, "prices.daily", cfg["archive"]):
            print("  skip prices.daily (already loaded)")
            return
        kept = files = data_lines = rejected = filtered = 0
        rejected_examples = []
        with zipfile.ZipFile(zpath) as zf, cur.copy(STOOQ_COPY) as cp:
            for name in zf.namelist():
                if not name.endswith(".txt") or not any(f"/{d}/" in name for d in cfg["include_dirs"]):
                    continue
                files += 1
                suffix = b"," + name.encode() + b"\n"
                lines = zf.read(name).splitlines()[1:]  # every line after the <TICKER>,<PER>,... header
                good = [ln for ln in lines if ln.count(b",") == 9]  # 10 fields; anything else is malformed
                rows = [ln + suffix for ln in good if ln.split(b",", 3)[2] >= start]
                data_lines += len(lines)
                rejected += len(lines) - len(good)
                filtered += len(good) - len(rows)
                if len(lines) != len(good) and len(rejected_examples) < 3:
                    bad = next(ln for ln in lines if ln.count(b",") != 9)
                    rejected_examples.append(f"{name}: {bad[:80].decode(errors='replace')!r}")
                kept += len(rows)
                cp.write(b"".join(rows))
        loaded = cur.rowcount
        if loaded != kept:
            raise RuntimeError(f"prices.daily: {kept:,} rows sent to COPY but {loaded:,} loaded")
        log_load(cur, "prices.daily", cfg["archive"], zpath.stat().st_size, data_lines, loaded, rejected, filtered)
        print(f"  loaded prices.daily: {loaded:,} rows from {files:,} stock files ({data_lines:,} data lines: "
              f"{rejected:,} rejected as malformed, {filtered:,} before {CONFIG['scope']['price_start_date']})")
        for ex in rejected_examples:
            print(f"    rejected e.g. {ex}")


def write_batch(coll, batch, attempts=3):
    # Upserts are idempotent, so a batch can safely be retried after a dropped connection.
    for attempt in range(1, attempts + 1):
        try:
            return coll.bulk_write(batch, ordered=False)
        except (AutoReconnect, OperationFailure):
            if attempt == attempts:
                raise
            time.sleep(2 * attempt)


INT64 = (-2**63, 2**63 - 1)
OVERSIZED_INTS = []  # (cik, value): JSON integers outside BSON's 64-bit range, stored as Decimal128


def companyfacts_members(zf: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
    return [i for i in zf.infolist() if re.fullmatch(r"CIK\d{10}\.json", i.filename)]


def load_companyfacts() -> MongoClient:
    """Stream companyfacts.zip into edgar.companyfacts: one member at a time (docs are up to ~9 MB of JSON), in
    batches of at most BATCH_DOCS documents / BATCH_BYTES of JSON, so memory stays flat."""
    BATCH_DOCS, BATCH_BYTES = 10, 16 << 20
    client = MongoClient(MONGO_URI)
    if "submissions" in client.edgar.list_collection_names():
        client.edgar.drop_collection("submissions")  # the earlier design's dataset; nothing reads it any more
        print("  dropped edgar.submissions (replaced by edgar.companyfacts)")
    coll = client.edgar.companyfacts
    zpath = SEED / "edgar" / CONFIG["sources"]["companyfacts"]["archive"]
    with zipfile.ZipFile(zpath) as zf:
        members = companyfacts_members(zf)
        if coll.estimated_document_count() == len(members) and coll.count_documents({}) == len(members):
            print(f"  skip edgar.companyfacts (already has {len(members):,} documents)")
            return client
        batch, size, t0 = [], 0, time.monotonic()
        for n, info in enumerate(members, 1):
            cik = info.filename[3:13]

            def parse_int(text, cik=cik):
                v = int(text)
                if INT64[0] <= v <= INT64[1]:
                    return v
                OVERSIZED_INTS.append((cik, text))
                return Decimal128(text)  # exact; extract_load writes it back as the same JSON number

            doc = json.loads(zf.read(info), parse_int=parse_int)
            doc["_id"] = cik  # "CIK0000320193.json" -> "0000320193"
            batch.append(ReplaceOne({"_id": cik}, doc, upsert=True))
            size += info.file_size
            if len(batch) >= BATCH_DOCS or size >= BATCH_BYTES:
                write_batch(coll, batch)
                batch, size = [], 0
            if n % 1000 == 0:
                print(f"    {n:,}/{len(members):,} documents ({time.monotonic() - t0:.0f}s)", flush=True)
        if batch:
            write_batch(coll, batch)
    print(f"  upserted edgar.companyfacts: {len(members):,} documents; {len(OVERSIZED_INTS)} integer value(s) beyond "
          f"64 bits stored as Decimal128: {OVERSIZED_INTS[:5]}")
    return client


def baseline_counts(conn, mongo: MongoClient) -> dict:
    counts = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "postgres": {}, "mongo": {}}
    with conn.cursor() as cur:
        for table in ("fsds.sub", "fsds.num"):
            cur.execute(f"SELECT source_quarter, count(*) FROM {table} GROUP BY 1 ORDER BY 1")
            by_q = dict(cur.fetchall())
            counts["postgres"][table] = {"total": sum(by_q.values()), "by_quarter": by_q}
        cur.execute("SELECT count(*), count(DISTINCT ticker), min(date), max(date) FROM prices.daily")
        total, tickers, dmin, dmax = cur.fetchone()
        counts["postgres"]["prices.daily"] = {"total": total, "tickers": tickers, "min_date": dmin, "max_date": dmax}
        cols = ("dataset", "source_file", "file_rows", "loaded_rows", "rejected_rows", "filtered_rows")
        cur.execute(f"SELECT {', '.join(cols)} FROM meta.load_log ORDER BY 1, 2")
        counts["load_log"] = [dict(zip(cols, r)) for r in cur.fetchall()]
    with zipfile.ZipFile(SEED / "edgar" / CONFIG["sources"]["companyfacts"]["archive"]) as zf:
        seed_files = len(companyfacts_members(zf))
    counts["mongo"]["edgar.companyfacts"] = {"documents": mongo.edgar.companyfacts.count_documents({}),
                                             "seed_files": seed_files}
    return counts


def write_counts(counts: dict):
    DOCS.mkdir(exist_ok=True)
    (DOCS / "step2_baseline_counts.json").write_text(json.dumps(counts, indent=2) + "\n")
    pg, mg = counts["postgres"], counts["mongo"]["edgar.companyfacts"]
    p = pg["prices.daily"]
    lines = [
        "# Step 2 Baseline Counts",
        "",
        f"Generated {counts['generated_at']} by `bootstrap/load_sources.py`.",
        "",
        "| Dataset | Source system | Object | Count |",
        "|---|---|---|---|",
        f"| FSDS submissions | PostgreSQL | `fsds.sub` | {pg['fsds.sub']['total']:,} rows |",
        f"| FSDS numeric values | PostgreSQL | `fsds.num` | {pg['fsds.num']['total']:,} rows |",
        f"| EDGAR companyfacts API | MongoDB | `edgar.companyfacts` | {mg['documents']:,} documents |",
        f"| Stooq daily prices | PostgreSQL | `prices.daily` | {p['total']:,} rows ({p['tickers']:,} tickers, {p['min_date']}–{p['max_date']}) |",
        "",
        "## By quarter",
        "",
        "| Quarter | `fsds.sub` | `fsds.num` |",
        "|---|---|---|",
    ]
    for q in CONFIG["scope"]["fsds_quarters"]:
        lines.append(f"| {q} | {pg['fsds.sub']['by_quarter'].get(q, 0):,} | {pg['fsds.num']['by_quarter'].get(q, 0):,} |")
    lines += ["", "## Load verification (seed file rows vs. rows loaded)", "",
              "File rows = every data line in the seed file(s). Rejected = malformed lines (Stooq lines without "
              "exactly 10 comma-separated fields); filtered = well-formed lines out of scope (Stooq rows dated before "
              f"{CONFIG['scope']['price_start_date']}). The check is file rows = loaded + rejected + filtered.", "",
              "| Dataset | Seed file | File rows | Loaded rows | Rejected (malformed) | Filtered (out of scope) | Match |",
              "|---|---|---|---|---|---|---|"]
    for r in counts["load_log"]:
        ok = "yes" if r["file_rows"] == r["loaded_rows"] + r["rejected_rows"] + r["filtered_rows"] else "no"
        lines.append(f"| {r['dataset']} | {r['source_file']} | {r['file_rows']:,} | {r['loaded_rows']:,} | "
                     f"{r['rejected_rows']:,} | {r['filtered_rows']:,} | {ok} |")
    ok = "yes" if mg["documents"] == mg["seed_files"] else "no"
    lines.append(f"| edgar.companyfacts | companyfacts.zip (CIK*.json members) | {mg['seed_files']:,} | {mg['documents']:,} | 0 | 0 | {ok} |")
    (DOCS / "step2_baseline_counts.md").write_text("\n".join(lines) + "\n")


def main():
    with psycopg.connect(PG_DSN) as conn:
        conn.execute((APP / "schema.sql").read_text())
        conn.commit()
        print("Loading FSDS -> Postgres")
        load_fsds(conn)
        print("Loading Stooq -> Postgres")
        load_stooq(conn)
        print("Loading EDGAR companyfacts -> MongoDB")
        mongo = load_companyfacts()
        write_counts(baseline_counts(conn, mongo))
    print("Bootstrap complete; baseline counts written to docs/step2_baseline_counts.md")


if __name__ == "__main__":
    main()
