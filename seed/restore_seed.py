"""`seed` compose service: make sure data/seed/ is complete before bootstrap runs.

- If data/seed/ already holds every expected file, do nothing.
- Otherwise download the archives listed in config/seed_mirror.toml (each
  file's `url`, else base_url/<name>; SEED_BASE_URL overrides base_url),
  verify size + SHA-256, and extract them. Archives already sitting in
  data/seed_dist/ with the right checksum are used without downloading.

This never contacts the SEC or Stooq, so repeated `docker compose up` runs
don't spam the original sources.
"""

import hashlib
import os
import shutil
import sys
import tarfile
import tomllib
import urllib.request
import zipfile
from pathlib import Path

APP = Path(__file__).resolve().parent
CONFIG = tomllib.loads((APP / "config" / "pipeline.toml").read_text())
MIRROR = tomllib.loads((APP / "config" / "seed_mirror.toml").read_text())
DATA = Path(os.environ.get("DATA_DIR", "/data"))
SEED = DATA / "seed"
DIST = DATA / "seed_dist"


def missing_seed_files() -> list[str]:
    missing = [f"fsds/{q}.zip" for q in CONFIG["scope"]["fsds_quarters"]
               if not (SEED / "fsds" / f"{q}.zip").exists()]
    if not (SEED / "stooq" / CONFIG["sources"]["stooq"]["archive"]).exists():
        missing.append("stooq/" + CONFIG["sources"]["stooq"]["archive"])
    if not (SEED / "edgar" / CONFIG["sources"]["companyfacts"]["archive"]).exists():
        missing.append("edgar/" + CONFIG["sources"]["companyfacts"]["archive"])
    return missing


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def fetch(base_url: str, spec: dict) -> Path:
    """Download one archive (cached in data/seed_dist/) and verify its size and SHA-256."""
    dest = DIST / spec["name"]
    if dest.exists() and dest.stat().st_size == spec["bytes"] and sha256(dest) == spec["sha256"]:
        return dest
    DIST.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"  downloading {spec['name']} ({spec['bytes'] / 1e6:,.0f} MB)...", flush=True)
    url = spec.get("url") or f"{base_url.rstrip('/')}/{spec['name']}"
    req = urllib.request.Request(url, headers={"User-Agent": "ds4300-seed"})
    with urllib.request.urlopen(req, timeout=120) as resp, open(tmp, "wb") as f:
        while chunk := resp.read(1 << 20):
            f.write(chunk)
    if tmp.stat().st_size != spec["bytes"] or sha256(tmp) != spec["sha256"]:
        tmp.unlink()
        sys.exit(f"{spec['name']}: size/checksum mismatch; the mirror copy is corrupt or out of date")
    tmp.replace(dest)
    return dest


def extract(archive: Path, spec: dict):
    target = (SEED / spec["extract_to"]).resolve()
    target.mkdir(parents=True, exist_ok=True)
    if archive.suffix == ".zip":  # the Stooq and companyfacts zips are used as-is, not unpacked
        shutil.copyfile(archive, target / archive.name)
        with zipfile.ZipFile(target / archive.name) as zf:
            if bad := zf.testzip():
                sys.exit(f"{archive.name}: corrupt member {bad}")
        return
    with tarfile.open(archive) as tar:
        tar.extractall(target, filter="data")  # "data" filter blocks path traversal


def main():
    missing = missing_seed_files()
    if not missing:
        print("Seed data already complete in data/seed/; nothing to download.")
        return
    print("Seed data incomplete:", ", ".join(missing))
    base_url = os.environ.get("SEED_BASE_URL") or MIRROR.get("base_url", "")
    if not base_url and not all(spec.get("url") for spec in MIRROR["files"]):
        sys.exit("No seed mirror configured. Set base_url in config/seed_mirror.toml (or SEED_BASE_URL), "
                 "or run seed/fetch_sources.py on the host. See README.md.")
    for spec in MIRROR["files"]:
        extract(fetch(base_url, spec), spec)
        print(f"  extracted {spec['name']}")
    if still := missing_seed_files():
        sys.exit("Seed data still incomplete after restore: " + ", ".join(still))
    print("Seed data restored and verified.")


if __name__ == "__main__":
    main()
