"""Step 7: serve the curated tables through Athena (Floci).

1. Confirms the gold Iceberg tables are registered in the Glue Data Catalog
   (Spark's Iceberg GlueCatalog registers them in Step 5) and documents them.
2. Saves every athena/queries/*.sql as an Athena named (saved) query,
   replacing an existing one with the same name, so reruns don't duplicate, and deletes
   saved queries on the gold database whose .sql file no longer exists.
3. Runs each saved query and writes the results to docs/step7_query_results.md,
   docs/step7_results/<query>.csv, and S3 (Athena's own output location).

Exits non-zero if a table is missing or a query fails.
"""

import csv
import os
import sys
import time
import tomllib
from datetime import datetime, timezone
from pathlib import Path

import boto3

APP = Path(__file__).resolve().parent
ROOT = APP.parent
CONFIG = tomllib.loads((ROOT / "config" / "pipeline.toml").read_text())
SERVE = CONFIG["serve"]
BUCKET = os.environ.get("S3_BUCKET") or CONFIG["bronze"]["bucket"]
OUTPUT = f"s3://{BUCKET}/{SERVE['results_prefix']}/"
DOCS = ROOT / "docs"

athena = boto3.client("athena")
glue = boto3.client("glue")


def document_catalog() -> list[str]:
    lines = ["## Glue Data Catalog", "",
             f"Iceberg tables in Glue database `{SERVE['database']}` (registered by Spark's Iceberg `GlueCatalog` in Step 5):", "",
             "| Table | Type | Format | Location | Columns |", "|---|---|---|---|---|"]
    tables = {t["Name"]: t for t in glue.get_tables(DatabaseName=SERVE["database"])["TableList"]}
    for name in SERVE["tables"]:
        if name not in tables:
            sys.exit(f"gold table {name} is not registered in Glue database {SERVE['database']}")
        t = tables[name]
        params = t.get("Parameters", {})
        cols = t.get("StorageDescriptor", {}).get("Columns", [])
        lines.append(f"| `{SERVE['database']}.{name}` | {t.get('TableType', '')} | {params.get('table_type', '')} "
                     f"| `{t.get('StorageDescriptor', {}).get('Location', '')}` | {len(cols)} |")
    return lines + [""]


def save_query(name: str, description: str, sql: str) -> str:
    """Create the named query, deleting any older one with the same name first."""
    ids = [i for page in athena.get_paginator("list_named_queries").paginate() for i in page["NamedQueryIds"]]
    for i in range(0, len(ids), 50):
        for q in athena.batch_get_named_query(NamedQueryIds=ids[i:i + 50])["NamedQueries"]:
            if q["Name"] == name:
                athena.delete_named_query(NamedQueryId=q["NamedQueryId"])
    return athena.create_named_query(Name=name, Description=description[:1024], Database=SERVE["database"],
                                     QueryString=sql)["NamedQueryId"]


def delete_stale_queries(current: set[str]) -> list[str]:
    """Delete named queries on the serve database whose .sql file was removed (e.g. after a query was renamed)."""
    ids = [i for page in athena.get_paginator("list_named_queries").paginate() for i in page["NamedQueryIds"]]
    removed = []
    for i in range(0, len(ids), 50):
        for q in athena.batch_get_named_query(NamedQueryIds=ids[i:i + 50])["NamedQueries"]:
            if q.get("Database") == SERVE["database"] and q["Name"] not in current:
                athena.delete_named_query(NamedQueryId=q["NamedQueryId"])
                removed.append(q["Name"])
    return removed


def run_query(sql: str) -> list[list[str]]:
    qid = athena.start_query_execution(QueryString=sql, QueryExecutionContext={"Database": SERVE["database"]},
                                       ResultConfiguration={"OutputLocation": OUTPUT})["QueryExecutionId"]
    deadline = time.time() + SERVE["query_timeout_seconds"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] not in ("QUEUED", "RUNNING"):
            break
        if time.time() > deadline:
            sys.exit(f"query {qid} timed out")
        time.sleep(1)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(status.get("StateChangeReason", status["State"]))
    rows = []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        rows += [[c.get("VarCharValue", "") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
    return rows  # first row is the header


def main():
    lines = ["# Step 7: Athena Query Results", "",
             f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')} by `athena/serve.py` (the `serve` "
             f"compose service) against Floci's Athena. Each query below is saved as an Athena named query; results "
             f"are also in `{OUTPUT}` and `docs/step7_results/<query>.csv`.", ""]
    lines += document_catalog()
    out_dir = DOCS / "step7_results"
    out_dir.mkdir(parents=True, exist_ok=True)
    failed = []
    paths = sorted((APP / "queries").glob("*.sql"))
    if removed := delete_stale_queries({p.stem for p in paths}):
        print(f"Deleted saved queries without a .sql file: {', '.join(sorted(removed))}")
    for stale in out_dir.glob("*.csv"):
        if stale.stem not in {p.stem for p in paths}:
            stale.unlink()
    for path in paths:
        sql = path.read_text()
        description = sql.splitlines()[0].lstrip("- ").strip()
        name = path.stem
        save_query(name, description, sql)
        start = time.time()
        try:
            rows = run_query(sql)
        except RuntimeError as e:
            print(f"{name}: FAILED {e}")
            failed.append(name)
            continue
        print(f"{name}: {len(rows) - 1} rows in {time.time() - start:.1f}s")
        with open(out_dir / f"{name}.csv", "w", newline="") as f:
            csv.writer(f).writerows(rows)
        lines += [f"## `{name}`", "", description, "",
                  "| " + " | ".join(rows[0]) + " |", "|" + "---|" * len(rows[0])]
        lines += ["| " + " | ".join(r) + " |" for r in rows[1:]]
        lines += ["", f"<details><summary>SQL</summary>\n\n```sql\n{sql.strip()}\n```\n</details>", ""]
    (DOCS / "step7_query_results.md").write_text("\n".join(lines) + "\n")
    if failed:
        sys.exit(f"{len(failed)} query(ies) failed: {', '.join(failed)}")
    print("Step 7 complete; results in docs/step7_query_results.md")


if __name__ == "__main__":
    main()
