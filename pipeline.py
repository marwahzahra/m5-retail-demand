"""Prepare the pinned M5 evaluation training split and run the portfolio query."""
import argparse
import csv
import hashlib
import json
import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent
URL = ("https://raw.githubusercontent.com/Nixtla/m5-forecasts/"
       "72b8e7fd3b565b3c538adcb1d1a05117d8562d7e/datasets/m5.zip")
CHECKSUM = "cc704ba15d6802f8262e6ec7d4c6041e4ad6366a94365e8c84f721e450eed774"
SALES = "sales_train_evaluation.csv"
MEMBERS = (SALES, "calendar.csv", "sell_prices.csv")
EXPECTED_ROWS = 30_490 * 1_941


def sql_path(path):
    return "'" + str(path.resolve()).replace("'", "''") + "'"


def prepare(data, archive=None):
    data.mkdir(parents=True, exist_ok=True)
    raw = data / "raw"
    raw.mkdir(exist_ok=True)
    if archive is None:
        archive = data / "m5.zip"
        if not archive.exists():
            partial = archive.with_suffix(".part")
            urllib.request.urlretrieve(URL, partial)
            partial.replace(archive)
    with archive.open("rb") as handle:
        if hashlib.file_digest(handle, "sha256").hexdigest() != CHECKSUM:
            raise ValueError("M5 archive checksum mismatch")
    with zipfile.ZipFile(archive) as zf:
        for name in MEMBERS:
            with zf.open(name) as source, (raw / name).open("wb") as dest:
                shutil.copyfileobj(source, dest)


def transform(data, dest):
    raw = data / "raw"
    con = duckdb.connect()
    con.execute("SET threads = 3")
    con.execute("SET memory_limit = '2GB'")
    con.execute(f"SET temp_directory = {sql_path(dest / 'spill')}")
    # The pinned mirror omits the Kaggle 'd' column. Dates are contiguous from d_1.
    con.execute(f"""CREATE TEMP TABLE calendar AS
        SELECT date_diff('day', DATE '2011-01-29', date::DATE) + 1 AS day_no,
               date::DATE AS sales_date, wm_yr_wk
        FROM read_csv_auto({sql_path(raw / 'calendar.csv')})""")
    con.execute(f"""CREATE TEMP TABLE prices AS
        SELECT store_id, item_id, wm_yr_wk, sell_price::DECIMAL(8,2) AS sell_price
        FROM read_csv_auto({sql_path(raw / 'sell_prices.csv')})""")
    con.execute(f"""CREATE TEMP TABLE wide AS SELECT *
        FROM read_csv_auto({sql_path(raw / SALES)}, all_varchar=true)""")
    id_columns = ['item_id', 'dept_id', 'cat_id', 'store_id', 'state_id']
    day_columns = [f'd_{i}' for i in range(1, 1942)]
    columns = [r[0] for r in con.execute("DESCRIBE wide").fetchall()]
    if set(columns) != set(id_columns + day_columns):
        raise ValueError("Unexpected M5 sales schema")
    keys = con.execute("SELECT count(*), count(DISTINCT (store_id, item_id)) FROM wide").fetchone()
    if keys != (30490, 30490):
        raise ValueError(f"Unexpected item-store keys: {keys}")
    parquet = dest / "daily"
    parquet.mkdir()
    stores = [r[0] for r in con.execute("SELECT DISTINCT store_id FROM wide ORDER BY 1").fetchall()]
    for store in stores:
        # Limit the unpivot and weekly price join to one store per file.
        con.execute("CREATE OR REPLACE TEMP TABLE one_store AS SELECT * FROM wide WHERE store_id=?", [store])
        con.execute(f"""COPY (
            WITH daily AS (
                UNPIVOT one_store ON COLUMNS('^d_[0-9]+$') INTO NAME day_key VALUE unit_text
            )
            SELECT d.store_id, d.item_id, d.dept_id, d.cat_id, d.state_id,
                   c.sales_date, d.unit_text::INTEGER AS units, p.sell_price
            FROM daily d JOIN calendar c ON c.day_no = substr(d.day_key, 3)::INTEGER
            LEFT JOIN prices p ON p.item_id = d.item_id AND p.store_id = d.store_id
                              AND p.wm_yr_wk = c.wm_yr_wk
            ORDER BY c.sales_date, d.item_id
        ) TO {sql_path(parquet / (store + '.parquet'))} (FORMAT PARQUET, COMPRESSION ZSTD)""")
        print(f"Transformed {store}", flush=True)
    con.execute(f"CREATE VIEW daily_sales AS SELECT * FROM read_parquet({sql_path(parquet / '*.parquet')})")
    rows, units, first, last, invalid = con.execute("""
        SELECT count(*), sum(units), min(sales_date), max(sales_date),
               count(*) FILTER (WHERE units < 0 OR units IS NULL OR sell_price <= 0)
        FROM daily_sales""").fetchone()
    if rows != EXPECTED_ROWS or invalid or len(stores) != 10:
        raise ValueError(f"Fact validation failed: {rows} rows, {invalid} invalid, {len(stores)} stores")
    query = (ROOT / 'sql/store_review.sql').read_text()
    result = con.execute(query)
    columns = [col[0] for col in result.description]
    records = result.fetchall()
    with (dest / "store_review.csv").open("w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(records)
    summary = dict(fact_rows=rows, units_sold=units, item_store_series=keys[0],
                   stores=len(stores), first_date=str(first), last_date=str(last),
                   archive_sha256=CHECKSUM)
    (dest / "audit.json").write_text(json.dumps(summary, indent=2) + "\n")
    con.close()
    shutil.rmtree(dest / 'spill', ignore_errors=True)
    print(json.dumps(summary))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    prepare(args.data, args.archive)
    final = args.data / 'curated'
    if final.exists():
        parser.exit("Curated output exists. Use a fresh --data directory to rebuild.\n")
    with tempfile.TemporaryDirectory(dir=args.data) as staging:
        build = Path(staging) / "curated"
        build.mkdir()
        transform(args.data, build)
        build.rename(final)
