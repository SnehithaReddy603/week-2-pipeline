import dlt
from pyspark.sql.functions import col, expr, avg, sum, count, weekofyear, year, row_number, desc
from pyspark.sql.window import Window

# Initialize DLT pipeline
@dlt.view
@dlt.expect("valid_trip_distance", "trip_distance > 0")
def bronze_trips():
    # In a real scenario, this would read from a streaming source
    # For example: return spark.readStream.format("cloudFiles")...
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load("dbfs:/databricks-datasets/nyctaxi/trip data/yellow_tripdata_2020-*.csv")
    )

@dlt.table
@dlt.expect_or_drop("valid_fare_amount", "fare_amount > 0")
def silver_cleaned_trips():
    return (
        dlt.read("bronze_trips")
        .withColumn("is_suspicious", 
                   (col("fare_amount") / col("trip_distance") > 10) &  # Arbitrary threshold
                   (col("trip_distance") > 0))
    )

@dlt.table
def silver_weekly_aggregates():
    return (
        dlt.read("silver_cleaned_trips")
        .withColumn("week", weekofyear("tpep_pickup_datetime"))
        .withColumn("year", year("tpep_pickup_datetime"))
        .groupBy("year", "week")
        .agg(
            count("*").alias("total_trips"),
            avg("trip_distance").alias("avg_distance"),
            avg("fare_amount").alias("avg_fare"),
            sum("passenger_count").alias("total_passengers")
        )
    )

@dlt.table
def gold_top_rides():
    window_spec = Window.orderBy(desc("fare_amount"))
    return (
        dlt.read("silver_cleaned_trips")
        .withColumn("row_num", row_number().over(window_spec))
        .filter(col("row_num") <= 3)
        .select(
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "passenger_count",
            "trip_distance",
            "fare_amount",
            "is_suspicious"
        )
    )
