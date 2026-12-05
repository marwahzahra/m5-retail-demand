"""Independently reproduce the store rankings from the pinned raw CSVs."""
import argparse
import csv
import datetime as dt
import json
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

from pipeline import SALES

START = dt.date(2016, 4, 18)
END = dt.date(2016, 5, 22)


def verify(data, result_dir):
    with (data / "raw/calendar.csv").open() as f:
        window = [(f"d_{i}", row['wm_yr_wk']) for i, row in enumerate(csv.DictReader(f), 1)
                  if START <= dt.date.fromisoformat(row['date']) <= END]
    assert len(window) == 35
    weeks = {week for _, week in window}
    priced = defaultdict(set)
    with (data / "raw/sell_prices.csv").open() as f:
        for row in csv.DictReader(f):
            if row['wm_yr_wk'] in weeks and Decimal(row['sell_price']) > 0:
                priced[row['store_id'], row['item_id']].add(row['wm_yr_wk'])
    eligible, flagged = Counter(), Counter()
    queue = []
    fact_rows = units = 0
    with (data / 'raw' / SALES).open() as f:
        reader = csv.reader(f)
        header = next(reader)
        positions = [header.index(key) for key, _ in window]
        store_index, item_index = header.index('store_id'), header.index('item_id')
        first_day = header.index('d_1')
        for row in reader:
            store, item = row[store_index], row[item_index]
            units += sum(map(int, row[first_day:]))
            fact_rows += len(row) - first_day
            obs = [int(row[i]) for i in positions]
            baseline_days = sum(x > 0 for x in obs[:28])
            if priced[store, item] == weeks and baseline_days >= 21:
                eligible[store] += 1
                if sum(obs[28:]) == 0:
                    flagged[store] += 1
                    queue.append((store, item, baseline_days, sum(obs[:28]), sum(obs[28:])))
    audit = json.loads((result_dir / 'audit.json').read_text())
    assert (fact_rows, units) == (audit['fact_rows'], audit['units_sold'])
    with (result_dir / 'store_review.csv').open() as f:
        summary = list(csv.DictReader(f))
    assert len(summary) == len(eligible) == 10
    for row in summary:
        store = row['store_id']
        assert int(row['flagged_items']) == flagged[store]
        assert int(row['eligible_items']) == eligible[store]
        assert Decimal(row['flagged_pct']) == round(Decimal(100) * flagged[store] / eligible[store], 2)
    with (result_dir / 'flagged_items.csv').open('w', newline='') as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(['store_id', 'item_id', 'baseline_selling_days', 'baseline_units', 'review_units'])
        writer.writerows(sorted(queue, key=lambda r: (-flagged[r[0]], r[0], -r[3], r[1])))
    print(f"Verified {fact_rows:,} observations, {units:,} units and {len(queue)} flagged store-items against the raw files.")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data', type=Path, default=Path('data'))
    args = parser.parse_args()
    verify(args.data, args.data / 'curated')
