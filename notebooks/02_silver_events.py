# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))           # notebooks/ → repo root → src/
from retail_lakehouse.transforms import clean_events  # the same rules the pytest suite checks

spark.conf.set("spark.sql.session.timeZone", "UTC")
bronze = spark.read.parquet("/Volumes/workspace/retail/landing/bronze/events")

silver = clean_events(bronze)                        # bronze -> silver (5 cleaning rules)

silver.write.format("delta").mode("overwrite").saveAsTable("workspace.retail.silver_events")

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE workspace.retail.silver_events CLUSTER BY (event_date);
# MAGIC OPTIMIZE workspace.retail.silver_events;

# COMMAND ----------

s = spark.table("workspace.retail.silver_events")
print(f"rows: {s.count():,}   (expect 109,820,004 = Oct 42,418,544 + Nov 67,401,460)")
print(f"null timestamps: {s.filter('event_ts IS NULL').count()}   (expect 0)")
display(s.limit(5))