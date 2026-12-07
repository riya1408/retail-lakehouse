# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))                 # notebooks/ → repo root → src/
from retail_lakehouse.transforms import clean_events, RAW_COLS
from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")

START, END = "2019-11-01", "2019-11-30"           # the slice this run is responsible for
silver_table = "workspace.retail.silver_events"

def rows_per_month():
    return (spark.table(silver_table)
            .groupBy(F.date_format("event_date", "yyyy-MM").alias("month")).count()
            .orderBy("month"))

display(rows_per_month())

# COMMAND ----------

bronze_nov = (spark.read.parquet("/Volumes/workspace/retail/landing/bronze/events")
                   .filter(F.col("event_date").between(START, END)))   # reads only November's folders

silver_nov = clean_events(bronze_nov)                                  # same tested rules as notebook 02

(silver_nov.write.format("delta").mode("overwrite")
    .option("replaceWhere", f"event_date >= '{START}' AND event_date <= '{END}'")
    .saveAsTable(silver_table))
print("November written")

# COMMAND ----------

display(rows_per_month())

nov_bronze   = bronze_nov.count()
nov_expected = bronze_nov.select(RAW_COLS).distinct().count()        # bronze minus duplicates
nov_silver   = spark.table(silver_table).filter(F.col("event_date").between(START, END)).count()
nov_nulls    = (spark.table(silver_table)
                .filter(F.col("event_date").between(START, END) & F.col("event_ts").isNull()).count())

print(f"November bronze rows:    {nov_bronze:,}")
print(f"November duplicates:     {nov_bronze - nov_expected:,}")
print(f"November silver rows:    {nov_silver:,}   (expect {nov_expected:,})")
print(f"November null timestamps: {nov_nulls}   (expect 0)")