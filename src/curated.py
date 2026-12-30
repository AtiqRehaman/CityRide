import os

# Windows Hadoop helper setup (pointing to <project_root>/hadoop)
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
hadoop_home = os.path.join(project_root, "hadoop")
if os.path.isdir(os.path.join(hadoop_home, "bin")):
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home
    os.environ["PATH"] = os.path.join(hadoop_home, "bin") + ";" + os.environ.get("PATH", "")

from pyspark.sql import SparkSession

CLEANED_PATH = "./data/processed/cityride_cleaned.parquet"
CURATED_DIR = "./data/curated"

os.makedirs(CURATED_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("CityRide_CurateAndAnalyze_SQL")
    .master("local[*]")
    .getOrCreate()
)

# 1. Read cleaned & enriched Parquet data and register as a temporary SQL view
df = spark.read.parquet(CLEANED_PATH).cache()
df.createOrReplaceTempView("cityride_trips")

total_trips = spark.sql("SELECT COUNT(*) AS cnt FROM cityride_trips").collect()[0]["cnt"]
print(f"Loaded cleaned trips: {total_trips:,}")

# ------------------------------------------------------------------
# ACTIVITY 7 & 8: Business Aggregations (Spark SQL only)
# ------------------------------------------------------------------
# 7a. Trip counts by pickup borough & zone
trips_by_zone = spark.sql("""
    SELECT
        pickup_borough,
        pickup_zone,
        COUNT(*) AS trip_count
    FROM cityride_trips
    GROUP BY pickup_borough, pickup_zone
    ORDER BY trip_count DESC
""")

# Register trips_by_zone view so the window query in Activity 9 can reuse it
trips_by_zone.createOrReplaceTempView("trips_by_zone")

# 7b. Demand by pickup hour & day of week
hourly_demand = spark.sql("""
    SELECT
        day_of_week,
        pickup_hour,
        COUNT(*) AS trip_count
    FROM cityride_trips
    GROUP BY day_of_week, pickup_hour
    ORDER BY day_of_week, pickup_hour
""")

# 7c. Top pickup-to-drop-off zone pairs
popular_routes = spark.sql("""
    SELECT
        pickup_borough,
        pickup_zone,
        dropoff_borough,
        dropoff_zone,
        COUNT(*) AS trip_count,
        ROUND(AVG(trip_distance), 2) AS avg_distance_mi,
        ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_min,
        ROUND(AVG(total_amount), 2) AS avg_total_amount
    FROM cityride_trips
    GROUP BY pickup_borough, pickup_zone, dropoff_borough, dropoff_zone
    ORDER BY trip_count DESC
""")

# 7d. Average distance, duration, and total fare by pickup borough
borough_metrics = spark.sql("""
    SELECT
        pickup_borough,
        COUNT(*) AS trip_count,
        ROUND(AVG(trip_distance), 2) AS avg_distance_mi,
        ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_min,
        ROUND(AVG(total_amount), 2) AS avg_total_amount
    FROM cityride_trips
    GROUP BY pickup_borough
    ORDER BY trip_count DESC
""")

# 7e. Payment type summary
payment_summary = spark.sql("""
    SELECT
        payment_type,
        COUNT(*) AS trip_count,
        ROUND(AVG(total_amount), 2) AS avg_total_amount,
        ROUND(AVG(tip_amount), 2) AS avg_tip_amount,
        ROUND(SUM(total_amount), 2) AS total_revenue
    FROM cityride_trips
    GROUP BY payment_type
    ORDER BY trip_count DESC
""")

# 8. Top pickup hours
top_hours = spark.sql("""
    SELECT
        pickup_hour,
        COUNT(*) AS trip_count,
        ROUND(AVG(total_amount), 2) AS avg_total_amount
    FROM cityride_trips
    GROUP BY pickup_hour
    ORDER BY trip_count DESC
""")

print("\n--- Borough Metrics (Spark SQL) ---")
borough_metrics.show(10, truncate=False)

# ------------------------------------------------------------------
# ACTIVITY 9: Window Function (Spark SQL only)
# ------------------------------------------------------------------
ranked_zones_by_borough = spark.sql("""
    WITH ranked AS (
        SELECT
            pickup_borough,
            pickup_zone,
            trip_count,
            DENSE_RANK() OVER (
                PARTITION BY pickup_borough
                ORDER BY trip_count DESC
            ) AS zone_rank
        FROM trips_by_zone
    )
    SELECT
        pickup_borough,
        pickup_zone,
        trip_count,
        zone_rank
    FROM ranked
    WHERE zone_rank <= 5
    ORDER BY pickup_borough, zone_rank
""")

print("\n--- Activity 9: Top 5 Pickup Zones per Borough ---")
ranked_zones_by_borough.show(30, truncate=False)

# ------------------------------------------------------------------
# ACTIVITY 10: Write Curated Parquet + CSV/JSON Samples
# ------------------------------------------------------------------
trips_by_zone.write.mode("overwrite").parquet(f"{CURATED_DIR}/trips_by_zone.parquet")
hourly_demand.write.mode("overwrite").parquet(f"{CURATED_DIR}/hourly_demand.parquet")
popular_routes.write.mode("overwrite").parquet(f"{CURATED_DIR}/popular_routes.parquet")
borough_metrics.write.mode("overwrite").parquet(f"{CURATED_DIR}/borough_metrics.parquet")
payment_summary.write.mode("overwrite").parquet(f"{CURATED_DIR}/payment_summary.parquet")
ranked_zones_by_borough.write.mode("overwrite").parquet(f"{CURATED_DIR}/ranked_zones_by_borough.parquet")
top_hours.write.mode("overwrite").parquet(f"{CURATED_DIR}/top_hours.parquet")

# Small sample outputs for easy inspection (CSV & JSON)
sample_df = spark.sql("SELECT * FROM cityride_trips LIMIT 1000")
sample_df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{CURATED_DIR}/samples/cleaned_sample_csv")
sample_df.coalesce(1).write.mode("overwrite").parquet(f"{CURATED_DIR}/samples/cleaned_sample_parquet")
borough_metrics.coalesce(1).write.mode("overwrite").json(f"{CURATED_DIR}/samples/borough_metrics_json")

# Compare file sizes: CSV vs Parquet on the same 1,000-row sample
def folder_size_kb(path):
    total_bytes = 0
    for root, _, files in os.walk(path):
        for name in files:
            if not name.endswith(".crc") and name != "_SUCCESS":
                total_bytes += os.path.getsize(os.path.join(root, name))
    return round(total_bytes / 1024, 2)

csv_kb = folder_size_kb(f"{CURATED_DIR}/samples/cleaned_sample_csv")
pq_kb = folder_size_kb(f"{CURATED_DIR}/samples/cleaned_sample_parquet")
print(f"\n--- Activity 10: 1,000-Row Sample Size Comparison ---")
print(f"CSV size     : {csv_kb} KB")
print(f"Parquet size : {pq_kb} KB")

print(f"\nCurated datasets saved to {CURATED_DIR}/")
spark.stop()