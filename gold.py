from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col

builder = SparkSession.builder \
    .appName("GoldPipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Create directory if it doesn't exist
import os
os.makedirs("data/gold_top_fares", exist_ok=True)

bronze_path = "data/bronze/"
gold_path = "data/gold_top_fares/"

df_bronze = spark.read.format("delta").load(bronze_path)

df_gold = df_bronze.orderBy(col("fare_amount").desc()).limit(3)
df_gold.write.format("delta").mode("overwrite").save(gold_path)

print("Gold table created!")
spark.stop()
