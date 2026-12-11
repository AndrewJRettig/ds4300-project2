"""One-time download of all source data into data/seed/ (git-ignored).

Run on the host before the first `docker compose up`. Every file is cached, so
rerunning only fetches what is missing and never re-requests the SEC.

    python seed/fetch_sources.py --stooq-zip ~/Downloads/d_us_txt.zip

Produces:
    data/seed/fsds/<quarter>.zip                 SEC Financial Statement Data Sets
    data/seed/edgar/companyfacts.zip             EDGAR companyfacts API, one CIK##########.json per company that
                                                 filed a 10-K/10-Q in the FSDS quarters (subset of the SEC's bulk
                                                 companyfacts.zip: one request instead of ~6,000)
    data/seed/edgar/companyfacts_missing_ciks.txt  in-scope CIKs the bulk file has no document for (no XBRL facts)
    data/seed/stooq/d_us_txt.zip                 Stooq U.S. daily prices (downloaded by hand)
"""

import argparse
import csv
import io
import os
import shutil
import time
import tomllib
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONFIG = tomllib.loads((ROOT / "config" / "pipeline.toml").read_text())
SEED = ROOT / CONFIG["paths"]["seed_dir"]


def load_dotenv():
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, val = line.split("=", 1)
                os.environ.setdefault(key.strip(), val.strip().strip('"'))


def http_get(url: str, ua: str, retries: int = 5) -> bytes | None:
    """GET with backoff on throttling/server errors. Returns None on 404."""
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": ua})
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code not in (429, 500, 502, 503, 504):
                raise
        except urllib.error.URLError:
            pass
        time.sleep(2 ** attempt)
    raise RuntimeError(f"Gave up on {url}")


def fetch_fsds(ua: str) -> list[Path]:
    paths = []
    for q in CONFIG["scope"]["fsds_quarters"]:
        dest = SEED / "fsds" / f"{q}.zip"
        if not dest.exists():
            print(f"Downloading FSDS {q}...")
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(http_get(CONFIG["sources"]["fsds"]["url_template"].format(quarter=q), ua))
            time.sleep(1)
        paths.append(dest)
    return paths


def in_scope_ciks(fsds_zips: list[Path]) -> list[int]:
    """CIKs that filed a 10-K/10-Q ([scope].forms) in the FSDS quarters: the companyfacts subset."""
    forms = set(CONFIG["scope"]["forms"])
    ciks = set()
    for z in fsds_zips:
        with zipfile.ZipFile(z) as zf, zf.open("sub.txt") as f:
            for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8"), delimiter="\t"):
                if row["form"] in forms:
                    ciks.add(int(row["cik"]))
    return sorted(ciks)


def fetch_companyfacts(ciks: list[int], ua: str):
    """Download the SEC's bulk companyfacts.zip once and keep only the in-scope filers.

    One 1.4 GB request instead of ~6,000 API calls. The result is a zip whose members
    are exactly what https://data.sec.gov/api/xbrl/companyfacts/CIK##########.json returns.
    """
    cfg = CONFIG["sources"]["companyfacts"]
    dest = SEED / "edgar" / cfg["archive"]
    if dest.exists():
        return
    bulk = ROOT / "data" / "downloads" / "companyfacts.zip"
    if not bulk.exists():
        print("Downloading SEC bulk companyfacts.zip (~1.4 GB)...")
        bulk.parent.mkdir(parents=True, exist_ok=True)
        req = urllib.request.Request(cfg["bulk_url"], headers={"User-Agent": ua})
        with urllib.request.urlopen(req, timeout=600) as resp, open(bulk.with_suffix(".part"), "wb") as f:
            shutil.copyfileobj(resp, f, 1 << 20)
        bulk.with_suffix(".part").replace(bulk)
    wanted = {f"CIK{c:010d}.json" for c in ciks}
    tmp = dest.with_suffix(".part")
    kept = 0
    with zipfile.ZipFile(bulk) as src, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as out:
        for info in src.infolist():
            if info.filename in wanted:
                out.writestr(info, src.read(info))
                kept += 1
    tmp.replace(dest)
    missing = sorted(wanted - set(zipfile.ZipFile(dest).namelist()))
    (SEED / "edgar" / "companyfacts_missing_ciks.txt").write_text("".join(m[3:13] + "\n" for m in missing))
    print(f"companyfacts: kept {kept} of {len(wanted)} in-scope CIKs ({len(missing)} have no XBRL facts)")


def copy_stooq(src: Path):
    dest = SEED / "stooq" / CONFIG["sources"]["stooq"]["archive"]
    if dest.exists():
        return
    if not src or not src.expanduser().exists():
        raise SystemExit(f"Stooq zip not found. Download it from {CONFIG['sources']['stooq']['download_page']} "
                         "and pass --stooq-zip.")
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src.expanduser(), dest)  # hard link: no extra disk space on the same volume
    except OSError:
        print("Copying Stooq zip...")
        shutil.copy2(src.expanduser(), dest)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stooq-zip", type=Path)
    args = parser.parse_args()

    load_dotenv()
    ua = os.environ.get("SEC_USER_AGENT")
    if not ua:
        raise SystemExit("Set SEC_USER_AGENT in .env (see .env.example).")

    copy_stooq(args.stooq_zip)
    zips = fetch_fsds(ua)
    ciks = in_scope_ciks(zips)
    fetch_companyfacts(ciks, ua)
    print(f"Seed data ready in {SEED}")


if __name__ == "__main__":
    main()
