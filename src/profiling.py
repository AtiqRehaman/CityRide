import os
import csv
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Ensure output folder exists
os.makedirs("./output/logs", exist_ok=True)

spark = (
    SparkSession.builder
    .appName("CityRide_RawDataAudit")
    .master("local[*]")
    .getOrCreate()
)

# 1. Load raw datasets
trips_path = "./data/raw/yellow_tripdata_2026-01.parquet"
zones_path = "./data/raw/taxi_zone_lookup.csv"

trips_df = spark.read.parquet(trips_path)
zones_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(zones_path)
)

total_trips = trips_df.count()
total_zones = zones_df.count()

issues = []

def record_issue(dataset, issue_name, count, total, note=""):
    pct = round((count / total) * 100, 4) if total > 0 else 0.0
    issues.append({
        "dataset": dataset,
        "issue": issue_name,
        "count": int(count),
        "percent": pct,
        "note": note,
    })

# ---------------------------------------------------------
# 2. TRIP DATA: Null checks on all columns
# ---------------------------------------------------------
null_exprs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in trips_df.columns]
null_counts = trips_df.select(null_exprs).collect()[0].asDict()
for col_name, cnt in null_counts.items():
    if cnt > 0:
        record_issue("yellow_tripdata_2026-01", f"Null values in {col_name}", cnt, total_trips)

# ---------------------------------------------------------
# 3. TRIP DATA: Business logic & validity checks
# ---------------------------------------------------------
trip_checks = [
    ("Drop-off before pickup",
     F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"),
     "Negative trip duration"),
    ("Zero-second trip (dropoff == pickup)",
     F.col("tpep_dropoff_datetime") == F.col("tpep_pickup_datetime"),
     "Zero duration"),
    ("Trip duration > 24 hours",
     (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) > 86400,
     "Potential outlier / stuck meter"),
    ("Pickup date outside Jan 2026",
     (F.col("tpep_pickup_datetime") < F.lit("2026-01-01")) | (F.col("tpep_pickup_datetime") >= F.lit("2026-02-01")),
     "Out-of-month record"),
    ("Zero trip_distance",
     F.col("trip_distance") == 0,
     "No distance recorded"),
    ("Negative trip_distance",
     F.col("trip_distance") < 0,
     "Invalid negative distance"),
    ("Extreme trip_distance (> 100 mi)",
     F.col("trip_distance") > 100,
     "Potential outlier"),
    ("passenger_count == 0 (non-null)",
     F.col("passenger_count") == 0,
     "Zero passengers"),
    ("passenger_count < 0 or > 9 (non-null)",
     (F.col("passenger_count") < 0) | (F.col("passenger_count") > 9),
     "Impossible passenger count"),
    ("Negative fare_amount",
     F.col("fare_amount") < 0,
     "Refund / reversal / error"),
    ("Zero fare_amount",
     F.col("fare_amount") == 0,
     "Zero base fare"),
    ("Negative tip_amount",
     F.col("tip_amount") < 0,
     "Invalid negative tip"),
    ("Negative total_amount",
     F.col("total_amount") < 0,
     "Refund / reversal / error"),
    ("Zero total_amount",
     F.col("total_amount") == 0,
     "Zero total charge"),
]

# Compute all trip checks in one pass over the DataFrame
agg_exprs = [F.sum(cond.cast("int")).alias(name) for name, cond, _ in trip_checks]
check_results = trips_df.select(agg_exprs).collect()[0].asDict()

for name, _, note in trip_checks:
    cnt = check_results[name] or 0
    if cnt > 0:
        record_issue("yellow_tripdata_2026-01", name, cnt, total_trips, note)

# ---------------------------------------------------------
# 4. TRIP DATA: Exact duplicate check (trip-level key)
# ---------------------------------------------------------
dedup_cols = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "PULocationID", "DOLocationID", "trip_distance", "total_amount",
]
distinct_count = trips_df.select(dedup_cols).distinct().count()
dup_count = total_trips - distinct_count
if dup_count > 0:
    record_issue(
        "yellow_tripdata_2026-01",
        "Duplicate trip rows (on key cols)",
        dup_count,
        total_trips,
        f"Key: {', '.join(dedup_cols)}",
    )

# ---------------------------------------------------------
# 5. ZONE LOOKUP: Nulls & unmatched LocationIDs
# ---------------------------------------------------------
zone_null_exprs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in zones_df.columns]
zone_nulls = zones_df.select(zone_null_exprs).collect()[0].asDict()
for col_name, cnt in zone_nulls.items():
    if cnt > 0:
        record_issue("taxi_zone_lookup", f"Null values in {col_name}", cnt, total_zones)

# Check LocationIDs in trips that do not exist in taxi_zone_lookup
valid_ids = zones_df.select(F.col("LocationID").alias("id")).distinct()

unmatched_pu = trips_df.join(F.broadcast(valid_ids), trips_df.PULocationID == valid_ids.id, "left_anti").count()
if unmatched_pu > 0:
    record_issue("yellow_tripdata_2026-01", "Unmatched PULocationID", unmatched_pu, total_trips, "Not in zone lookup")

unmatched_do = trips_df.join(F.broadcast(valid_ids), trips_df.DOLocationID == valid_ids.id, "left_anti").count()
if unmatched_do > 0:
    record_issue("yellow_tripdata_2026-01", "Unmatched DOLocationID", unmatched_do, total_trips, "Not in zone lookup")

# ---------------------------------------------------------
# 6. Save results to TXT and CSV
# ---------------------------------------------------------
txt_out = "./output/logs/raw_data_issues.txt"
csv_out = "./output/logs/raw_data_issues.csv"

with open(txt_out, "w", encoding="utf-8") as f:
    f.write("CITYRIDE RAW DATA QUALITY AUDIT REPORT\n")
    f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
    f.write(f"Trips rows: {total_trips:,} | Zone lookup rows: {total_zones:,}\n")
    f.write("=" * 85 + "\n")
    f.write(f"{'Dataset':<26} {'Issue':<38} {'Count':>10} {'%':>8}  Note\n")
    f.write("-" * 85 + "\n")
    for row in issues:
        f.write(
            f"{row['dataset']:<26} {row['issue']:<38} "
            f"{row['count']:>10,} {row['percent']:>7.3f}%  {row['note']}\n"
        )
    if not issues:
        f.write("No issues detected.\n")

with open(csv_out, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=["dataset", "issue", "count", "percent", "note"])
    writer.writeheader()
    writer.writerows(issues)

print(f"Audit complete. Found {len(issues)} issue categories.")
print(f"Saved report to:\n  - {txt_out}\n  - {csv_out}")

spark.stop()