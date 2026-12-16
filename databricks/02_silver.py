# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table("workspace.default.bronze_usgs_earthquakes")
j = "feature_json"

parsed = bronze.select(
    F.col("feature_id").alias("earthquake_id"),
    F.get_json_object(j, "$.properties.mag").cast("double").alias("magnitude"),
    F.get_json_object(j, "$.properties.place").alias("place"),
    F.timestamp_millis(F.get_json_object(j, "$.properties.time").cast("long")).alias("occurred_at"),
    F.timestamp_millis(F.get_json_object(j, "$.properties.updated").cast("long")).alias("usgs_updated_at"),
    F.get_json_object(j, "$.geometry.coordinates[0]").cast("double").alias("longitude"),
    F.get_json_object(j, "$.geometry.coordinates[1]").cast("double").alias("latitude"),
    F.get_json_object(j, "$.geometry.coordinates[2]").cast("double").alias("depth_km"),
    F.get_json_object(j, "$.properties.type").alias("event_type"),
    F.get_json_object(j, "$.properties.status").alias("review_status"),
    "ingested_at",
    "source_file")

w = Window.partitionBy("earthquake_id").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())
silver = parsed.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# COMMAND ----------

silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.silver_earthquakes")

s = spark.table("workspace.default.silver_earthquakes")
display(s.agg(
    F.count("*").alias("rows"),
    F.countDistinct("earthquake_id").alias("unique_ids"),
    F.min("occurred_at").alias("oldest"),
    F.max("occurred_at").alias("newest")))