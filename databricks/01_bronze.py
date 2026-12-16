# Databricks notebook source
display(dbutils.fs.ls("/Volumes/workspace/default/landing"))

# COMMAND ----------

from pyspark.sql import functions as F

raw = (spark.read
       .option("multiLine", True)
       .json("/Volumes/workspace/default/landing/*.geojson.gz"))

raw.printSchema()

# COMMAND ----------

bronze_new = (raw
    .select(
        F.col("_metadata.file_name").alias("source_file"),
        F.col("metadata.count").alias("feed_count"),
        F.explode("features").alias("f"))
    .select(
        F.col("f.id").alias("feature_id"),
        F.to_json("f").alias("feature_json"),
        "source_file",
        "feed_count",
        F.current_timestamp().alias("ingested_at")))

display(bronze_new.groupBy("source_file", "feed_count").count())

# COMMAND ----------

table = "workspace.default.bronze_usgs_earthquakes"

if spark.catalog.tableExists(table):
    done = [r.source_file for r in spark.table(table).select("source_file").distinct().collect()]
    to_load = bronze_new.filter(~F.col("source_file").isin(done))
else:
    to_load = bronze_new

n = to_load.count()
if n > 0:
    to_load.write.mode("append").saveAsTable(table)
print(f"New rows written: {n}")
print(f"Bronze total:     {spark.table(table).count()}")

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.bronze_usgs_earthquakes

# COMMAND ----------

