from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("CityRideAnalytics")
    .master("local[*]")
    .getOrCreate()
)

trips_df = spark.read.parquet("./data/raw/yellow_tripdata_2026-01.parquet")
zones_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("./data/raw/taxi_zone_lookup.csv")
)

print("./data/raw/yellow_tripdata_2026-01.parquet")
trips_df.printSchema()

print("./data/raw/taxi_zone_lookup.csv")
zones_df.printSchema()


key_cols = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "PULocationID", "DOLocationID", "trip_distance",
    "passenger_count", "fare_amount", "tip_amount",
    "total_amount", "payment_type"
]
trips_df.select(
    [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in key_cols]
).show(vertical=True)

input("Open http://localhost:4040 in your browser. Press Enter to stop...")
spark.stop()