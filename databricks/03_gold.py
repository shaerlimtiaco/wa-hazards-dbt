# Databricks notebook source
from pyspark.sql import functions as F

cities = (spark.read
          .option("header", True)
          .option("inferSchema", True)
          .csv("/Volumes/workspace/default/landing/cities.csv"))

cities.printSchema()
display(cities)

# COMMAND ----------

quakes = (spark.table("workspace.default.silver_earthquakes")
          .filter((F.col("event_type") == "earthquake") & (F.col("review_status") != "deleted")))

R = 6371008.8  # Earth radius in meters, same as BigQuery
c = cities.select("city", "county",
                  F.radians("latitude").alias("clat"), F.radians("longitude").alias("clon"))
q = quakes.select("earthquake_id", "magnitude", "depth_km", "occurred_at",
                  F.radians("latitude").alias("qlat"), F.radians("longitude").alias("qlon"))

a = (F.sin((F.col("qlat") - F.col("clat")) / 2) ** 2
     + F.cos("clat") * F.cos("qlat") * F.sin((F.col("qlon") - F.col("clon")) / 2) ** 2)

pairs = c.crossJoin(q).withColumn("dist_m", 2 * R * F.asin(F.sqrt(a)))

fct = (pairs.filter(F.col("dist_m") <= 16093.44)
       .select(F.concat_ws("|", "city", "earthquake_id").alias("city_quake_id"),
               "city", "county", "earthquake_id", "magnitude", "depth_km", "occurred_at",
               F.to_date("occurred_at").alias("occurred_date"),
               F.round(F.col("dist_m") / 1609.344, 2).alias("distance_mi")))

fct.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_fct_city_earthquakes")

g = spark.table("workspace.default.gold_fct_city_earthquakes")
display(g.agg(F.count("*").alias("pairs"),
              F.countDistinct("earthquake_id").alias("unique_quakes"),
              F.max("distance_mi").alias("max_distance_mi")))

# COMMAND ----------

per_city = g.groupBy("city").agg(
    F.countDistinct("earthquake_id").alias("quakes_within_10mi"),
    F.max("magnitude").alias("strongest_magnitude"),
    F.max("occurred_at").alias("most_recent_quake_at"))

mart = (cities.select("city", "county")
        .join(per_city, "city", "left")
        .fillna({"quakes_within_10mi": 0}))

mart.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_mart_city_earthquakes")
display(spark.table("workspace.default.gold_mart_city_earthquakes").orderBy(F.desc("quakes_within_10mi")))