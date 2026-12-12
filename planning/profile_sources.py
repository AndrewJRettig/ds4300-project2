"""Step 1 feasibility check: profile the three sources before building the pipeline.

Downloads one FSDS quarter and the SEC ticker map (cached, so reruns make no
requests), scans the local Stooq zip, and writes docs/step1_profile.md.

Usage:
    python planning/profile_sources.py --stooq-zip ~/Downloads/d_us_txt.zip [--quarter 2026q3]
"""

import argparse
import csv
import io
import json
import os
import tomllib
import urllib.request
import zipfile
from collections import Counter
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONFIG = tomllib.loads((ROOT / "config" / "pipeline.toml").read_text())
CACHE = ROOT / "data" / "planning"


def download(url: str, dest: Path) -> Path:
    """Fetch url once; later runs reuse the cached file."""
    if dest.exists():
        return dest
    ua = os.environ.get("SEC_USER_AGENT")
    if not ua:
        raise SystemExit("Set SEC_USER_AGENT (see .env.example) before downloading from the SEC.")
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = urllib.request.Request(url, headers={"User-Agent": ua})
    with urllib.request.urlopen(req) as resp, open(dest, "wb") as f:
        f.write(resp.read())
    return dest


def norm_ticker(t: str) -> str:
    t = t.strip().upper()
    if t.endswith(".US"):
        t = t[:-3]
    return t.replace(".", "-").replace("/", "-")


def read_tsv(zf: zipfile.ZipFile, name: str):
    with zf.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace"), delimiter="\t")


def profile_fsds(zip_path: Path) -> dict:
    tags = CONFIG["financial_tags"]
    wanted = {t for group in tags.values() if isinstance(group, list) for t in group} | {"EntityCommonStockSharesOutstanding"}
    with zipfile.ZipFile(zip_path) as zf:
        subs = list(read_tsv(zf, "sub.txt"))
        num_rows, num_cols, tag_counts = 0, None, Counter()
        for row in read_tsv(zf, "num.txt"):
            num_cols = num_cols or list(row.keys())
            num_rows += 1
            if row["tag"] in wanted and not row["segments"] and not row["coreg"]:
                tag_counts[row["tag"]] += 1
    forms = Counter(s["form"] for s in subs)
    filer_ciks = {int(s["cik"]) for s in subs if s["form"] in CONFIG["scope"]["forms"]}
    return {
        "sub_rows": len(subs),
        "sub_columns": list(subs[0].keys()),
        "num_rows": num_rows,
        "num_columns": num_cols,
        "forms": forms.most_common(8),
        "tag_counts": {t: tag_counts.get(t, 0) for t in sorted(wanted)},
        "filer_ciks": filer_ciks,
    }


def profile_stooq(zip_path: Path) -> dict:
    include = CONFIG["sources"]["stooq"]["include_dirs"]
    with zipfile.ZipFile(zip_path) as zf:
        names = [n for n in zf.namelist() if n.endswith(".txt")]
        stock_files = [n for n in names if any(f"/{d}/" in n for d in include)]
        sample = next(n for n in stock_files if n.endswith("/aapl.us.txt"))
        with zf.open(sample) as f:
            lines = f.read().decode().splitlines()
    tickers = {norm_ticker(Path(n).name[: -len(".txt")]) for n in stock_files}
    return {
        "total_files": len(names),
        "stock_files": len(stock_files),
        "tickers": tickers,
        "header": lines[0],
        "last_row": lines[-1],
    }


def profile_ticker_join(ticker_map_path: Path, filer_ciks: set, stooq_tickers: set) -> dict:
    data = json.loads(ticker_map_path.read_text())
    rows = [dict(zip(data["fields"], r)) for r in data["data"]]
    cik_to_tickers: dict[int, list[str]] = {}
    for r in rows:
        cik_to_tickers.setdefault(int(r["cik"]), []).append(norm_ticker(r["ticker"]))
    with_ticker = {c for c in filer_ciks if c in cik_to_tickers}
    matched = {c for c in with_ticker if any(t in stooq_tickers for t in cik_to_tickers[c])}
    unmatched = sorted(with_ticker - matched)[:10]
    return {
        "sec_tickers": len(rows),
        "filers": len(filer_ciks),
        "with_ticker": len(with_ticker),
        "matched": len(matched),
        "unmatched_sample": [cik_to_tickers[c][0] for c in unmatched],
    }


def pct(a: int, b: int) -> str:
    return f"{100 * a / b:.0f}%" if b else "n/a"


def write_report(quarter: str, fsds: dict, stooq: dict, join: dict) -> Path:
    tag_rows = "\n".join(f"| `{t}` | {n:,} |" for t, n in fsds["tag_counts"].items())
    forms = ", ".join(f"{f} {n:,}" for f, n in fsds["forms"])
    report = f"""# Step 1 Source Profile

Generated {date.today()} by `planning/profile_sources.py` (FSDS quarter `{quarter}`).

## FSDS ({quarter})
- `sub.txt`: {fsds['sub_rows']:,} rows
- `num.txt`: {fsds['num_rows']:,} rows; columns `{', '.join(fsds['num_columns'])}`
- Top forms: {forms}

Company-level rows (no `segments`/`coreg`) for tags the business questions need:

| Tag | Rows |
|---|---|
{tag_rows}

## Stooq (`d_us_txt.zip`)
- {stooq['total_files']:,} files total; {stooq['stock_files']:,} stock files (ETFs excluded)
- Header: `{stooq['header']}`
- Latest AAPL row: `{stooq['last_row']}`

## Ticker join (FSDS CIK -> SEC ticker -> Stooq)
- SEC ticker map: {join['sec_tickers']:,} tickers
- 10-K/10-Q filer CIKs in {quarter}: {join['filers']:,}
- With an SEC ticker: {join['with_ticker']:,} ({pct(join['with_ticker'], join['filers'])})
- Ticker found in Stooq: {join['matched']:,} ({pct(join['matched'], join['with_ticker'])} of those with a ticker)
- Sample unmatched tickers: {', '.join(join['unmatched_sample'])}
"""
    out = ROOT / "docs" / "step1_profile.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text(report)
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stooq-zip", type=Path, required=True)
    parser.add_argument("--quarter", default=CONFIG["scope"]["fsds_quarters"][-1])
    args = parser.parse_args()

    # Step 1 history: written for the first design (EDGAR submissions API). That config section was removed in the
    # 2026-12-11 redesign, so its one setting used here is kept locally. Not used by the pipeline.
    edgar_cfg = CONFIG["sources"].get("edgar", {"ticker_map_url": "https://www.sec.gov/files/company_tickers_exchange.json"})
    fsds_cfg = CONFIG["sources"]["fsds"]
    seed_zip = ROOT / CONFIG["paths"]["seed_dir"] / "fsds" / f"{args.quarter}.zip"
    fsds_zip = seed_zip if seed_zip.exists() else download(
        fsds_cfg["url_template"].format(quarter=args.quarter), CACHE / f"{args.quarter}.zip")
    ticker_map = download(edgar_cfg["ticker_map_url"], CACHE / "company_tickers_exchange.json")

    print("Profiling FSDS (reads ~4M num rows, takes a minute)...")
    fsds = profile_fsds(fsds_zip)
    print("Profiling Stooq...")
    stooq = profile_stooq(args.stooq_zip.expanduser())
    join = profile_ticker_join(ticker_map, fsds["filer_ciks"], stooq["tickers"])
    print(f"Wrote {write_report(args.quarter, fsds, stooq, join)}")


if __name__ == "__main__":
    main()
