from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = SparkSession.builder \
    .appName("BronzePipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Create directories if they don't exist
import os
os.makedirs("data/raw", exist_ok=True)
os.makedirs("data/bronze", exist_ok=True)

raw_path = "data/raw/"
bronze_path = "data/bronze/"

# Read raw CSV/JSON
df_raw = spark.read.format("csv").option("header", True).option("inferSchema", True).load(raw_path)

# Apply expectation: remove records with non-positive trip_distance
df_clean = df_raw.filter("trip_distance > 0")

df_clean.write.format("delta").mode("overwrite").save(bronze_path)

print("Bronze table created!")
spark.stop()
