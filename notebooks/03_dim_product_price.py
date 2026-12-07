# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))                 # notebooks/ → repo root → src/
from retail_lakehouse.transforms import daily_prices, build_price_scd2, scd2_violations
from pyspark.sql import functions as F

# This notebook builds the price history FROM SCRATCH for October only.
# November is added on top by notebook 08 (incremental SCD2 MERGE).
silver_oct = (spark.table("workspace.retail.silver_events")
              .filter(F.col("event_date") <= "2019-10-31"))

daily = daily_prices(silver_oct)                   # one price per product per day (last valid price)
print(f"product-days: {daily.count():,}")

# COMMAND ----------

dim = build_price_scd2(daily)                      # new version only when the price moves >= 1%
print(f"price versions: {dim.count():,}")

dim.write.format("delta").mode("overwrite").saveAsTable("workspace.retail.dim_product_price")

# COMMAND ----------

d = spark.table("workspace.retail.dim_product_price")
print(f"versions: {d.count():,}   products: {d.select('product_id').distinct().count():,}")

# The three SCD2 rules: one current row per product, unique keys, no gaps/overlaps
print(scd2_violations(d), "  (all expect 0)")

# Look at the product whose price changed most often
top = d.groupBy("product_id").count().orderBy(F.desc("count")).first()["product_id"]
display(d.filter(F.col("product_id") == top).orderBy("version"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*)           AS purchase_rows_after_join,
# MAGIC        count(p.price_key) AS matched_to_a_version
# MAGIC FROM workspace.retail.silver_events e
# MAGIC LEFT JOIN workspace.retail.dim_product_price p
# MAGIC   ON  e.product_id = p.product_id
# MAGIC   AND e.event_date BETWEEN p.valid_from AND p.valid_to
# MAGIC WHERE e.event_type = 'purchase' AND e.is_valid_price