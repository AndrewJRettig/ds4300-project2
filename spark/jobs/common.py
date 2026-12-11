"""Shared Spark setup: config, SparkSession (S3A for bronze, Iceberg catalog for silver), bronze lookup.

Storage and catalog target Floci (a local AWS emulator: S3 + Glue) via AWS_ENDPOINT_URL / S3_ENDPOINT_URL
(path-style S3); with those unset the same code talks to real AWS. Bucket = S3_BUCKET env var, else [bronze].bucket.
Credentials: standard AWS env vars (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, optional AWS_SESSION_TOKEN
as issued by AWS Academy Learner Lab, AWS_REGION).
Catalog: [silver].catalog_type, overridable with ICEBERG_CATALOG_TYPE:
  glue   - Glue Data Catalog (the target; Glue database = namespace), data files via Iceberg S3FileIO
  hadoop - metadata files under the warehouse path via S3A; only for tests against a store without Glue
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import tomli
from pyspark.sql import SparkSession

APP = Path("/app")
CONFIG = tomli.loads((APP / "config" / "pipeline.toml").read_text())
BRONZE = CONFIG["bronze"]
SILVER = CONFIG["silver"]
CATALOG = SILVER["catalog"]
NAMESPACE = f"{CATALOG}.{SILVER['namespace']}"


def env(name: str, default: str | None = None) -> str | None:
    """Env var, treating empty strings (compose's `${X:-}`) as unset."""
    return os.environ.get(name) or default


BUCKET = env("S3_BUCKET", BRONZE["bucket"])
WAREHOUSE = f"s3://{BUCKET}/{SILVER['warehouse_prefix'].strip('/')}/"

CATALOG_TYPE = env("ICEBERG_CATALOG_TYPE", SILVER["catalog_type"])
S3_ENDPOINT = env("S3_ENDPOINT_URL", env("AWS_ENDPOINT_URL"))
AWS_ENDPOINT = env("AWS_ENDPOINT_URL")  # Glue (and other AWS APIs) endpoint, e.g. Floci; unset = real AWS
REGION = env("AWS_REGION", env("AWS_DEFAULT_REGION", "us-east-1"))
AWS_KEY, AWS_SECRET, AWS_TOKEN = env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY"), env("AWS_SESSION_TOKEN")


def spark_session(app_name: str) -> SparkSession:
    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "48")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         # Iceberg's Arrow-vectorized Parquet reader segfaults the JVM (shaded Netty/Arrow off-heap memory)
         # under arm64 Docker Desktop; the row-based reader is correct and fast enough for these sizes.
         .config("spark.sql.iceberg.vectorization.enabled", "false"))

    # Bronze (and the hadoop catalog) go through Hadoop S3A.
    # s3:// is mapped to S3A too, so Iceberg maintenance (remove_orphan_files) can list s3:// table locations.
    s3a = {"fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem", "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
           "fs.s3a.endpoint": S3_ENDPOINT or f"s3.{REGION}.amazonaws.com",
           "fs.s3a.endpoint.region": REGION}
    if S3_ENDPOINT:
        s3a.update({"fs.s3a.path.style.access": "true",
                    "fs.s3a.connection.ssl.enabled": str(S3_ENDPOINT.startswith("https")).lower()})
    if AWS_KEY:
        s3a.update({"fs.s3a.access.key": AWS_KEY, "fs.s3a.secret.key": AWS_SECRET})
        if AWS_TOKEN:
            s3a.update({"fs.s3a.session.token": AWS_TOKEN, "fs.s3a.aws.credentials.provider":
                        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"})
        else:
            s3a["fs.s3a.aws.credentials.provider"] = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    for k, v in s3a.items():
        b = b.config(f"spark.hadoop.{k}", v)

    cat = f"spark.sql.catalog.{CATALOG}"
    b = b.config(cat, "org.apache.iceberg.spark.SparkCatalog")
    if CATALOG_TYPE == "glue":
        # Glue client and S3FileIO use the AWS SDK v2 default chain, i.e. the AWS_* env vars.
        b = (b.config(f"{cat}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
              .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
              .config(f"{cat}.warehouse", WAREHOUSE)
              .config(f"{cat}.client.region", REGION))
        if AWS_ENDPOINT:
            b = b.config(f"{cat}.glue.endpoint", AWS_ENDPOINT)
        if S3_ENDPOINT:
            b = b.config(f"{cat}.s3.endpoint", S3_ENDPOINT).config(f"{cat}.s3.path-style-access", "true")
    elif CATALOG_TYPE == "hadoop":
        b = (b.config(f"{cat}.type", "hadoop")
              .config(f"{cat}.warehouse", re.sub(r"^s3://", "s3a://", WAREHOUSE)))
    else:
        raise ValueError(f"Unknown catalog_type {CATALOG_TYPE!r} (expected glue or hadoop)")

    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def latest_bronze(spark: SparkSession, dataset: str) -> tuple[str, dict]:
    """Newest s3a://<bucket>/raw/<dataset>/<YYYY-MM-DD>/ that has a _manifest.json (completion marker). Read the data
    with bronze_files(prefix, manifest): only the files the manifest lists belong to the load."""
    jvm = spark.sparkContext._jvm
    root = jvm.org.apache.hadoop.fs.Path(f"s3a://{BUCKET}/{BRONZE['raw_prefix']}/{dataset}/")
    fs = root.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    dates = sorted((s.getPath().getName() for s in fs.listStatus(root) if s.isDirectory()
                    and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s.getPath().getName())), reverse=True)
    for d in dates:
        prefix = f"{root.toString().rstrip('/')}/{d}/"
        manifest = jvm.org.apache.hadoop.fs.Path(prefix + "_manifest.json")
        if fs.exists(manifest):
            # Spark's file readers skip '_'-prefixed files, so read the manifest through the FS API.
            stream = fs.open(manifest)
            try:
                text = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
            finally:
                stream.close()
            return prefix, json.loads(text)
    raise RuntimeError(f"No complete bronze load (with _manifest.json) for {dataset}")


def bronze_files(prefix: str, manifest: dict) -> list[str]:
    """Full paths of exactly the data files the manifest lists. Readers must use this, never a glob over the
    prefix: a failed or in-progress extract can leave files in the prefix that the manifest doesn't list."""
    files = [prefix + f["file"] for f in manifest["files"]]
    if not files:
        raise RuntimeError(f"Manifest for {prefix} lists no files")
    return files
