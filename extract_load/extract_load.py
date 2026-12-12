"""Step 3: copy each source dataset unchanged to s3://<bucket>/raw/<dataset>/<date>/ (Postgres as
all-string Parquet, Mongo as gzipped JSON Lines) with a _manifest.json listing the files to read.

Usage: python extract_load.py [dataset ...]   (default: all datasets in [bronze.datasets])
"""

import gzip
import json
import os
import sys
import tempfile
import time
import tomllib
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from bson import json_util
from bson.decimal128 import Decimal128
from psycopg import sql
from pymongo import MongoClient

APP = Path(__file__).resolve().parent
CONFIG = tomllib.loads((APP / "config" / "pipeline.toml").read_text())
BRONZE = CONFIG["bronze"]
BRONZE["bucket"] = os.environ.get("S3_BUCKET") or BRONZE["bucket"]  # S3 bucket names are global
DOCS = APP / "docs"
MANIFEST_DIR = DOCS / "step3_manifests"
BASELINE = DOCS / "step2_baseline_counts.json"

PG_DSN = os.environ["PG_DSN"]
MONGO_URI = os.environ["MONGO_URI"]
FETCH_BATCH = 100_000  # rows per fetch / Parquet row group


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def s3_client():
    # Path-style S3: bucket subdomains (ds4300-lake.floci) don't resolve locally.
    return boto3.client("s3", region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
                        config=Config(s3={"addressing_style": "path"}))


def ensure_bucket(s3, bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except s3.exceptions.ClientError as e:
        if e.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise  # 403: name owned by another account
        region = s3.meta.region_name
        kwargs = {} if region == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": region}}
        s3.create_bucket(Bucket=bucket, **kwargs)
        print(f"Created bucket {bucket} in {region}")


def list_keys(s3, bucket, prefix) -> dict:
    keys = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.update({o["Key"]: o["Size"] for o in page.get("Contents", [])})
    return keys


def extract_postgres(conn, obj, out_dir, run_id) -> tuple[int, list[dict]]:
    """Stream a table into Parquet parts. Returns (source row count, files)."""
    table = sql.Identifier(*obj.split("."))
    rows_per_part = BRONZE["rows_per_part"]
    files, writer = [], None
    # REPEATABLE READ: count and extract see the same snapshot.
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(table))
        source_rows = cur.fetchone()[0]
    with conn.cursor(name="extract") as cur:
        cur.execute(sql.SQL("SELECT * FROM {}").format(table))
        # All columns are TEXT, so all strings here.
        schema = pa.schema([(d.name, pa.string()) for d in cur.description])
        while rows := cur.fetchmany(FETCH_BATCH):
            if writer is None or files[-1]["rows"] >= rows_per_part:
                if writer:
                    writer.close()
                files.append({"file": f"part-{run_id}-{len(files):05d}.parquet", "rows": 0})
                writer = pq.ParquetWriter(out_dir / files[-1]["file"], schema)
            columns = [pa.array(col, type=pa.string()) for col in zip(*rows)]
            writer.write_batch(pa.RecordBatch.from_arrays(columns, schema=schema))
            files[-1]["rows"] += len(rows)
    if writer:
        writer.close()
    conn.commit()
    return source_rows, files


def bson_default(o):
    """JSON for BSON types json.dumps can't handle. Decimal128 ints (oversized values from bootstrap) go back to
    plain numbers; anything else uses relaxed Extended JSON."""
    if isinstance(o, Decimal128):
        d = o.to_decimal()
        if d == d.to_integral_value():
            return int(d)
    return json_util.default(o, json_options=json_util.RELAXED_JSON_OPTIONS)


def extract_mongo(mongo, obj, out_dir, run_id) -> tuple[int, list[dict]]:
    """Write one JSON line per document into gzip parts. Small cursor batches since docs are up to ~9 MB."""
    db, coll = obj.split(".", 1)
    collection = mongo[db][coll]
    source_docs = collection.count_documents({})
    files, out = [], None
    for doc in collection.find({}, batch_size=8).sort("_id", 1):
        if out is None or files[-1]["rows"] >= BRONZE["docs_per_part"]:
            if out:
                out.close()
            files.append({"file": f"part-{run_id}-{len(files):05d}.jsonl.gz", "rows": 0})
            out = gzip.open(out_dir / files[-1]["file"], "wt", encoding="utf-8", compresslevel=6)
        out.write(json.dumps(doc, default=bson_default, ensure_ascii=False, separators=(",", ":")) + "\n")
        files[-1]["rows"] += 1
    if out:
        out.close()
    if (after := collection.count_documents({})) != source_docs:
        raise RuntimeError(f"{obj} changed during extract ({source_docs:,} -> {after:,} documents)")
    return source_docs, files


def baseline_count(source, obj):
    if not BASELINE.exists():
        return None, None
    counts = json.loads(BASELINE.read_text())
    entry = counts.get(source, {}).get(obj, {})
    return entry.get("total", entry.get("documents")), counts.get("generated_at")


def publish(s3, bucket, prefix, staging, files, manifest) -> int:
    """Upload new parts, then replace _manifest.json, then delete old objects, so the prefix always has a
    good load. Returns the number of objects deleted."""
    manifest_key = prefix + "_manifest.json"
    for f in files:
        s3.upload_file(str(staging / f["file"]), bucket, prefix + f["file"])
    expected = {prefix + f["file"]: f["bytes"] for f in files}
    uploaded = {k: v for k, v in list_keys(s3, bucket, prefix).items() if k in expected}
    if uploaded != expected:
        raise RuntimeError(f"s3://{bucket}/{prefix}: uploaded files do not match the staged files; manifest not replaced")
    manifest["loaded_at"] = now()
    s3.put_object(Bucket=bucket, Key=manifest_key, ContentType="application/json",
                  Body=json.dumps(manifest, indent=2).encode())
    stale = [k for k in list_keys(s3, bucket, prefix) if k not in expected and k != manifest_key]
    for i in range(0, len(stale), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in stale[i:i + 1000]]})
    # Prefix should now hold only our files plus the manifest.
    actual = list_keys(s3, bucket, prefix)
    actual.pop(manifest_key)
    if actual != expected:
        raise RuntimeError(f"s3://{bucket}/{prefix} does not match the staged files after cleanup")
    return len(stale)


def run_dataset(name, spec, load_date, s3, conn, mongo) -> dict:
    bucket, source, obj = BRONZE["bucket"], spec["source"], spec["object"]
    prefix = f"{BRONZE['raw_prefix']}/{name}/{load_date}/"
    print(f"{name}: {source} {obj} -> s3://{bucket}/{prefix}")
    started, t0 = now(), time.monotonic()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    with tempfile.TemporaryDirectory() as tmp:
        staging = Path(tmp)
        if source == "postgres":
            source_count, files = extract_postgres(conn, obj, staging, run_id)
            fmt = {"format": "parquet", "compression": "snappy"}
        else:
            source_count, files = extract_mongo(mongo, obj, staging, run_id)
            fmt = {"format": "jsonl", "compression": "gzip",
                   "json_mode": "plain JSON, one document per line (MongoDB relaxed Extended JSON for non-JSON BSON types)"}
        for f in files:
            f["bytes"] = (staging / f["file"]).stat().st_size
            f["key"] = prefix + f["file"]
        extracted = sum(f["rows"] for f in files)
        baseline, baseline_at = baseline_count(source, obj)
        manifest = {
            "dataset": name,
            "load_date": load_date,
            "source": {"system": source, "database": "sources" if source == "postgres" else obj.split(".")[0],
                       "object": obj},
            "target": f"s3://{bucket}/{prefix}",
            "run_id": run_id,
            **fmt,
            "extract_started_at": started,
            "extract_finished_at": now(),
            "files": files,
            "file_count": len(files),
            "total_bytes": sum(f["bytes"] for f in files),
            "total_rows": extracted,
            "counts": {
                "source_at_extract": source_count,
                "step2_baseline": baseline,
                "step2_baseline_generated_at": baseline_at,
                "extracted": extracted,
                "extracted_matches_source": extracted == source_count,
                "extracted_matches_step2_baseline": extracted == baseline,
            },
        }
        if extracted != source_count:
            # Nothing uploaded yet, so the previous load stays.
            raise RuntimeError(f"{name}: extracted {extracted:,} rows but source has {source_count:,}")
        removed = publish(s3, bucket, prefix, staging, files, manifest)
    manifest["seconds"] = round(time.monotonic() - t0, 1)
    print(f"  {extracted:,} rows in {len(files)} file(s), {manifest['total_bytes'] / 1e6:,.1f} MB, "
          f"{manifest['seconds']}s; matches source: True, matches Step 2 baseline: {extracted == baseline}; "
          f"{removed} superseded object(s) removed from the prefix")
    return manifest


def write_summary():
    # Skip stale manifests of datasets no longer in the config.
    manifests = [json.loads(p.read_text()) for p in sorted(MANIFEST_DIR.glob("*.json")) if p.stem in BRONZE["datasets"]]
    lines = [
        "# Step 3 Extract Counts",
        "",
        f"Generated {now()} by `extract_load/extract_load.py` from the latest manifest of each dataset "
        "(full copies in this folder; the originals are `_manifest.json` in each S3 prefix).",
        "",
        "| Dataset | Source | Load date | Files | MB | Step 2 baseline | Source at extract | Extracted | = source | = baseline |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for m in manifests:
        c = m["counts"]
        base = "n/a" if c["step2_baseline"] is None else f"{c['step2_baseline']:,}"
        lines.append(
            f"| `{m['dataset']}` | {m['source']['system']} `{m['source']['object']}` | {m['load_date']} | "
            f"{m['file_count']} | {m['total_bytes'] / 1e6:,.1f} | {base} | {c['source_at_extract']:,} | "
            f"{c['extracted']:,} | {'yes' if c['extracted_matches_source'] else 'no'} | "
            f"{'yes' if c['extracted_matches_step2_baseline'] else 'no'} |")
    (MANIFEST_DIR / "summary.md").write_text("\n".join(lines) + "\n")


def main():
    datasets = BRONZE["datasets"]
    selected = sys.argv[1:] or list(datasets)
    if unknown := set(selected) - set(datasets):
        sys.exit(f"Unknown dataset(s): {', '.join(sorted(unknown))}")
    load_date = datetime.now(timezone.utc).date().isoformat()
    s3 = s3_client()
    ensure_bucket(s3, BRONZE["bucket"])
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    failed = []
    with psycopg.connect(PG_DSN) as conn, MongoClient(MONGO_URI) as mongo:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        for name in selected:
            try:
                manifest = run_dataset(name, datasets[name], load_date, s3, conn, mongo)
            except Exception as exc:
                conn.rollback()
                print(f"  FAILED: {exc}")
                failed.append(name)
                continue
            (MANIFEST_DIR / f"{name}.json").write_text(json.dumps(manifest, indent=2) + "\n")
    write_summary()
    if failed:
        sys.exit(f"Extract/load failed for: {', '.join(failed)}")
    print(f"Extract/load complete for {len(selected)} dataset(s); summary in docs/step3_manifests/summary.md")


if __name__ == "__main__":
    main()
