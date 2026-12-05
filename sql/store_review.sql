-- One observation per store and item in the 35-day window.
WITH item_windows AS (
    SELECT store_id, item_id,
           SUM(CASE WHEN sales_date < DATE '2016-05-16' AND units > 0 THEN 1 ELSE 0 END) AS baseline_selling_days,
           SUM(CASE WHEN sales_date >= DATE '2016-05-16' THEN units ELSE 0 END) AS review_units,
           COUNT(sell_price) AS priced_days
    FROM daily_sales
    WHERE sales_date BETWEEN DATE '2016-04-18' AND DATE '2016-05-22'
    GROUP BY store_id, item_id
), store_counts AS (
    SELECT store_id,
           SUM(CASE WHEN priced_days = 35 AND baseline_selling_days >= 21 THEN 1 ELSE 0 END) AS eligible_items,
           SUM(CASE WHEN priced_days = 35 AND baseline_selling_days >= 21 AND review_units = 0 THEN 1 ELSE 0 END) AS flagged_items
    FROM item_windows
    GROUP BY store_id
)
SELECT store_id, eligible_items, flagged_items,
       ROUND(100.0 * CAST(flagged_items AS DOUBLE) / NULLIF(eligible_items, 0), 2) AS flagged_pct
FROM store_counts
ORDER BY flagged_items DESC, store_id
