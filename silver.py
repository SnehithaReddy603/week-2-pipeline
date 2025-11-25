from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import weekofyear, col

builder = SparkSession.builder \
    .appName("SilverPipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Create directories if they don't exist
import os
os.makedirs("data/silver_suspicious", exist_ok=True)
os.makedirs("data/silver_weekly", exist_ok=True)

bronze_path = "data/bronze/"
silver_suspicious_path = "data/silver_suspicious/"
silver_weekly_path = "data/silver_weekly/"

df_bronze = spark.read.format("delta").load(bronze_path)

# Suspicious rides: fare much greater than trip distance
df_suspicious = df_bronze.filter(col("fare_amount") > col("trip_distance") * 10)
df_suspicious.write.format("delta").mode("overwrite").save(silver_suspicious_path)

# Weekly aggregates
df_weekly = df_bronze.groupBy(weekofyear("tpep_pickup_datetime").alias("week"),
                             col("PULocationID").alias("pickup_location")) \
    .agg({"trip_distance": "avg",
         "fare_amount": "avg",
         "passenger_count": "sum"})

df_weekly.write.format("delta").mode("overwrite").save(silver_weekly_path)

print("Silver tables created!")
spark.stop()
