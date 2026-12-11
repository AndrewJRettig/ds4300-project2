-- Source-system tables. Columns are TEXT on purpose: the source mirrors the
-- published files exactly (leading zeros, blanks, odd values intact). Typing
-- happens in Spark during Step 4.

CREATE SCHEMA IF NOT EXISTS fsds;
CREATE SCHEMA IF NOT EXISTS prices;
CREATE SCHEMA IF NOT EXISTS meta;

-- One row per EDGAR filing (submission).
CREATE TABLE IF NOT EXISTS fsds.sub (
    adsh TEXT, cik TEXT, name TEXT, sic TEXT,
    countryba TEXT, stprba TEXT, cityba TEXT, zipba TEXT, bas1 TEXT, bas2 TEXT, baph TEXT,
    countryma TEXT, stprma TEXT, cityma TEXT, zipma TEXT, mas1 TEXT, mas2 TEXT,
    countryinc TEXT, stprinc TEXT, ein TEXT, former TEXT, changed TEXT,
    afs TEXT, wksi TEXT, fye TEXT, form TEXT, period TEXT, fy TEXT, fp TEXT,
    filed TEXT, accepted TEXT, prevrpt TEXT, detail TEXT, instance TEXT, nciks TEXT, aciks TEXT,
    source_quarter TEXT NOT NULL
);

-- One row per reported numeric value (tag x period x dimensions) in a filing.
CREATE TABLE IF NOT EXISTS fsds.num (
    adsh TEXT, tag TEXT, version TEXT, ddate TEXT, qtrs TEXT, uom TEXT,
    segments TEXT, coreg TEXT, value TEXT, footnote TEXT,
    source_quarter TEXT NOT NULL
);

-- One row per ticker per trading day.
CREATE TABLE IF NOT EXISTS prices.daily (
    ticker TEXT, per TEXT, date TEXT, time TEXT,
    open TEXT, high TEXT, low TEXT, close TEXT, vol TEXT, openint TEXT,
    source_file TEXT NOT NULL
);

-- Which seed files have been loaded, so reruns of `docker compose up` skip them.
CREATE TABLE IF NOT EXISTS meta.load_log (
    dataset     TEXT NOT NULL,
    source_file TEXT NOT NULL,
    file_bytes  BIGINT NOT NULL,
    file_rows   BIGINT NOT NULL,
    loaded_rows BIGINT NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, source_file)
);
-- file_rows = every data line in the seed file = loaded_rows + rejected_rows + filtered_rows.
-- rejected_rows: malformed lines dropped (wrong field count); filtered_rows: well-formed lines out of scope
-- (Stooq rows dated before [scope].price_start_date). Both are 0 for FSDS.
ALTER TABLE meta.load_log ADD COLUMN IF NOT EXISTS rejected_rows BIGINT NOT NULL DEFAULT 0;
ALTER TABLE meta.load_log ADD COLUMN IF NOT EXISTS filtered_rows BIGINT NOT NULL DEFAULT 0;
