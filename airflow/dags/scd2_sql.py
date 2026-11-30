"""SQL for the monthly SCD2 price MERGE (staged-updates pattern), run on the Databricks SQL warehouse.
Same logic as notebook 08: a changed product enters twice - real key (close the current version)
and NULL key (insert the new versions). Unchanged products are not sent at all."""

THRESHOLD = 0.01   # a move of 1% or more is a real price change


def staged_view_sql(dim, silver, start, end):
    return f"""
CREATE OR REPLACE TEMPORARY VIEW staged AS
WITH month_daily AS (            -- one price per product per day: last valid price that day
    SELECT product_id, event_date, max_by(price, event_ts) AS price
    FROM {silver}
    WHERE event_date BETWEEN '{start}' AND '{end}' AND is_valid_price
    GROUP BY product_id, event_date
),
timeline AS (                    -- each product's CURRENT version acts as "yesterday" (seed row)
    SELECT *,
           lag(price) OVER (PARTITION BY product_id ORDER BY event_date) AS prev_price,
           max(last_version) OVER (PARTITION BY product_id)               AS max_last_version
    FROM (
        SELECT product_id, event_date, price, CAST(NULL AS INT) AS last_version, false AS is_seed
        FROM month_daily
        UNION ALL
        SELECT product_id, valid_from, price, version, true
        FROM {dim} WHERE is_current
    )
),
changes AS (                     -- keep only days that start a new version
    SELECT product_id, event_date AS valid_from, price, max_last_version
    FROM timeline
    WHERE NOT is_seed
      AND (prev_price IS NULL OR abs(price / prev_price - 1) >= {THRESHOLD})
),
new_versions AS (
    SELECT product_id, price, valid_from,
           coalesce(date_sub(lead(valid_from) OVER w, 1), DATE'9999-12-31') AS valid_to,
           lead(valid_from) OVER w IS NULL                                    AS is_current,
           coalesce(max_last_version, 0) + row_number() OVER w               AS version,
           xxhash64(product_id, valid_from)                                   AS price_key,
           max_last_version IS NOT NULL                                       AS existing_product
    FROM changes
    WINDOW w AS (PARTITION BY product_id ORDER BY valid_from)
)
-- copy 2 (NULL key): every new version gets inserted
SELECT CAST(NULL AS BIGINT) AS merge_key, price_key, product_id, version, price,
       valid_from, valid_to, is_current, CAST(NULL AS DATE) AS close_to
FROM new_versions
UNION ALL
-- copy 1 (real key): close the current version the day before the first change this month
SELECT product_id, NULL, product_id, NULL, NULL, NULL, NULL, NULL, date_sub(min(valid_from), 1)
FROM new_versions
WHERE existing_product
GROUP BY product_id
"""


def merge_sql(dim):
    return f"""
MERGE INTO {dim} t
USING staged s
ON t.product_id = s.merge_key AND t.is_current = true
WHEN MATCHED THEN
  UPDATE SET t.is_current = false, t.valid_to = s.close_to
WHEN NOT MATCHED THEN
  INSERT (price_key, product_id, version, price, valid_from, valid_to, is_current)
  VALUES (s.price_key, s.product_id, s.version, s.price, s.valid_from, s.valid_to, s.is_current)
"""
