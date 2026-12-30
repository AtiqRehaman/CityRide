import os

project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
hadoop_home = os.path.join(project_root, "hadoop")

os.environ["HADOOP_HOME"] = hadoop_home
os.environ["hadoop.home.dir"] = hadoop_home
os.environ["PATH"] = os.path.join(hadoop_home, "bin") + ";" + os.environ.get("PATH", "")

import csv
from datetime import datetime
from pyspark.sql import SparkSession


# ------------------------------------------------------------------
# Configuration (adjust thresholds here without touching pipeline logic)
# ------------------------------------------------------------------
TRIPS_PATH = "./data/raw/yellow_tripdata_2026-01.parquet"
ZONES_PATH = "./data/raw/taxi_zone_lookup.csv"
CLEANED_OUT = "./data/processed/cityride_cleaned.parquet"
QUARANTINE_OUT = "./data/processed/cityride_quarantined.parquet"
REPORT_TXT = "./output/logs/cleaning_report.txt"
REPORT_CSV = "./output/logs/cleaning_report.csv"

REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "passenger_count",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "payment_type",
]

DEDUP_KEY_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "total_amount",
]

THRESHOLDS = {
    "min_duration_min": 0.0,       # strictly greater than 0
    "max_duration_min": 1440.0,    # 24 hours
    "min_distance_mi": 0.0,        # strictly greater than 0
    "max_distance_mi": 100.0,
    "min_passengers": 1,
    "max_passengers": 9,
    "allow_null_passengers": True, # keeps rows where passenger_count is NULL
    "min_fare_amount": 0.0,        # strictly greater than 0
    "min_tip_amount": 0.0,         # >= 0
    "min_total_amount": 0.0,       # strictly greater than 0
}


def build_validation_rules(target_month: str, cfg: dict):
    """Return a list of (rule_name, sql_failure_condition) tuples."""
    rules = [
        (
            "missing_timestamps",
            "tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL",
        ),
        (
            f"out_of_target_month ({target_month})",
            f"DATE_FORMAT(tpep_pickup_datetime, 'yyyy-MM') != '{target_month}'",
        ),
        (
            "invalid_duration_non_positive",
            f"trip_duration_minutes <= {cfg['min_duration_min']}",
        ),
        (
            f"invalid_duration_gt_{int(cfg['max_duration_min'])}_min",
            f"trip_duration_minutes > {cfg['max_duration_min']}",
        ),
        (
            "invalid_distance_non_positive",
            f"trip_distance <= {cfg['min_distance_mi']}",
        ),
        (
            f"invalid_distance_gt_{int(cfg['max_distance_mi'])}_mi",
            f"trip_distance > {cfg['max_distance_mi']}",
        ),
        (
            "invalid_fare_amount",
            f"fare_amount IS NULL OR fare_amount <= {cfg['min_fare_amount']}",
        ),
        (
            "invalid_tip_amount",
            f"tip_amount IS NULL OR tip_amount < {cfg['min_tip_amount']}",
        ),
        (
            "invalid_total_amount",
            f"total_amount IS NULL OR total_amount <= {cfg['min_total_amount']}",
        ),
    ]

    if cfg["allow_null_passengers"]:
        passenger_fail = (
            f"passenger_count IS NOT NULL AND "
            f"(passenger_count < {cfg['min_passengers']} OR passenger_count > {cfg['max_passengers']})"
        )
    else:
        passenger_fail = (
            f"passenger_count IS NULL OR "
            f"passenger_count < {cfg['min_passengers']} OR passenger_count > {cfg['max_passengers']}"
        )

    rules.append(("invalid_passenger_count", passenger_fail))
    return rules


def main():
    os.makedirs(os.path.dirname(CLEANED_OUT), exist_ok=True)
    os.makedirs(os.path.dirname(REPORT_TXT), exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("CityRide_CleanAndEnrich_SQL")
        .master("local[*]")
        .getOrCreate()
    )

    # 1. Read raw datasets and register temporary views
    trips_raw = spark.read.parquet(TRIPS_PATH)
    zones_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(ZONES_PATH)
    )

    trips_raw.createOrReplaceTempView("trips_raw")
    zones_raw.createOrReplaceTempView("zones_raw")

    raw_count = spark.sql("SELECT COUNT(*) AS cnt FROM trips_raw").collect()[0]["cnt"]

    # 2. Validate required columns exist
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in trips_raw.columns]
    if missing_cols:
        raise ValueError(f"Missing required columns in trip dataset: {missing_cols}")

    # 3. Select required columns & derive fields using Spark SQL
    selected_cols_sql = ", ".join(REQUIRED_COLUMNS)
    trips = spark.sql(f"""
        SELECT
            {selected_cols_sql},
            TO_DATE(tpep_pickup_datetime) AS pickup_date,
            HOUR(tpep_pickup_datetime) AS pickup_hour,
            DATE_FORMAT(tpep_pickup_datetime, 'E') AS day_of_week,
            ROUND(
                (UNIX_TIMESTAMP(tpep_dropoff_datetime) - UNIX_TIMESTAMP(tpep_pickup_datetime)) / 60.0,
                2
            ) AS trip_duration_minutes
        FROM trips_raw
    """)
    trips.createOrReplaceTempView("trips_derived")

    # 4. Dynamically detect the dominant pickup month (yyyy-MM)
    target_month = spark.sql("""
        SELECT DATE_FORMAT(tpep_pickup_datetime, 'yyyy-MM') AS ym
        FROM trips_derived
        WHERE tpep_pickup_datetime IS NOT NULL
        GROUP BY DATE_FORMAT(tpep_pickup_datetime, 'yyyy-MM')
        ORDER BY COUNT(*) DESC
        LIMIT 1
    """).collect()[0]["ym"]

    # 5. Build and apply dynamic SQL validation rules
    rules = build_validation_rules(target_month, THRESHOLDS)

    # Collect per-rule failure counts in a single pass
    rule_sum_sql = ",\n            ".join(
        f"SUM(CASE WHEN COALESCE(({cond}), false) THEN 1 ELSE 0 END) AS `{name}`"
        for name, cond in rules
    )
    rule_counts = spark.sql(f"""
        SELECT
            {rule_sum_sql}
        FROM trips_derived
    """).collect()[0].asDict()

    # Tag each row with an array of violated rule names using SQL FILTER
    reason_elements_sql = ",\n                ".join(
        f"CASE WHEN COALESCE(({cond}), false) THEN '{name}' ELSE NULL END"
        for name, cond in rules
    )
    tagged = spark.sql(f"""
        SELECT
            *,
            FILTER(
                ARRAY(
                    {reason_elements_sql}
                ),
                x -> x IS NOT NULL
            ) AS quarantine_reasons
        FROM trips_derived
    """)
    tagged.createOrReplaceTempView("trips_tagged")

    valid_trips = spark.sql("""
        SELECT *
        FROM trips_tagged
        WHERE SIZE(quarantine_reasons) = 0
    """).drop("quarantine_reasons")
    valid_trips.createOrReplaceTempView("valid_trips")

    quarantined_trips = spark.sql("""
        SELECT *
        FROM trips_tagged
        WHERE SIZE(quarantine_reasons) > 0
    """)
    quarantined_trips.createOrReplaceTempView("quarantined_trips")

    # 6. Deduplicate valid records using ROW_NUMBER() in Spark SQL
    dedup_key_sql = ", ".join(DEDUP_KEY_COLUMNS)
    valid_dedup = spark.sql(f"""
        SELECT * EXCEPT (rn)
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY {dedup_key_sql}
                    ORDER BY tpep_pickup_datetime
                ) AS rn
            FROM valid_trips
        )
        WHERE rn = 1
    """)
    valid_dedup.createOrReplaceTempView("valid_dedup")

    valid_before_dedup = spark.sql("SELECT COUNT(*) AS cnt FROM valid_trips").collect()[0]["cnt"]
    valid_final_count = spark.sql("SELECT COUNT(*) AS cnt FROM valid_dedup").collect()[0]["cnt"]
    duplicates_removed = valid_before_dedup - valid_final_count
    quarantined_count = spark.sql("SELECT COUNT(*) AS cnt FROM quarantined_trips").collect()[0]["cnt"]

    # 7. Double join with Taxi Zone Lookup using Spark SQL BROADCAST hints
    enriched = spark.sql("""
        SELECT /*+ BROADCAST(pu), BROADCAST(do) */
            t.*,
            pu.Borough AS pickup_borough,
            pu.Zone AS pickup_zone,
            do.Borough AS dropoff_borough,
            do.Zone AS dropoff_zone
        FROM valid_dedup t
        LEFT JOIN zones_raw pu
            ON t.PULocationID = pu.LocationID
        LEFT JOIN zones_raw do
            ON t.DOLocationID = do.LocationID
    """)
    enriched.createOrReplaceTempView("enriched_trips")

    metrics = spark.sql("""
        SELECT
            COUNT(*) AS enriched_count,
            SUM(CASE WHEN pickup_zone IS NULL THEN 1 ELSE 0 END) AS missing_pu,
            SUM(CASE WHEN dropoff_zone IS NULL THEN 1 ELSE 0 END) AS missing_do,
            SUM(CASE WHEN passenger_count IS NULL THEN 1 ELSE 0 END) AS null_passengers_retained
        FROM enriched_trips
    """).collect()[0]

    enriched_count = metrics["enriched_count"]
    missing_pu = metrics["missing_pu"] or 0
    missing_do = metrics["missing_do"] or 0
    null_passengers_retained = metrics["null_passengers_retained"] or 0

    # 8. Write Parquet outputs
    enriched.write.mode("overwrite").parquet(CLEANED_OUT)
    quarantined_trips.write.mode("overwrite").parquet(QUARANTINE_OUT)

    # 9. Write cleaning & reconciliation reports
    retention_pct = (enriched_count / raw_count) * 100 if raw_count else 0.0
    quarantine_pct = (quarantined_count / raw_count) * 100 if raw_count else 0.0

    with open(REPORT_TXT, "w", encoding="utf-8") as f:
        f.write("CITYRIDE DATA CLEANING & ENRICHMENT REPORT\n")
        f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"Detected target month: {target_month}\n")
        f.write("=" * 72 + "\n")
        f.write("1. ROW COUNT RECONCILIATION\n")
        f.write("-" * 72 + "\n")
        f.write(f"Raw input rows                   : {raw_count:>12,}\n")
        f.write(f"Quarantined (invalid) rows       : {quarantined_count:>12,} ({quarantine_pct:.2f}%)\n")
        f.write(f"Valid rows (before dedup)        : {valid_before_dedup:>12,}\n")
        f.write(f"Duplicates removed               : {duplicates_removed:>12,}\n")
        f.write(f"Final cleaned rows               : {valid_final_count:>12,}\n")
        f.write(f"Rows after zone joins            : {enriched_count:>12,} ({retention_pct:.2f}% retained)\n")
        f.write(f"Join row-count check passed      : {enriched_count == valid_final_count}\n")
        f.write(f"NULL passenger_count retained    : {null_passengers_retained:>12,}\n")
        f.write(f"Missing pickup_zone after join   : {missing_pu:>12,}\n")
        f.write(f"Missing dropoff_zone after join  : {missing_do:>12,}\n")
        f.write("\n2. RULES TRIGGERED (a single row may trigger multiple rules)\n")
        f.write("-" * 72 + "\n")
        for name, _ in rules:
            cnt = rule_counts[name] or 0
            f.write(f"{name:<42}: {cnt:>10,}\n")
        f.write(f"\nOutputs saved:\n  - {CLEANED_OUT}\n  - {QUARANTINE_OUT}\n")

    with open(REPORT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["metric", "value"])
        writer.writerow(["target_month", target_month])
        writer.writerow(["raw_input_rows", raw_count])
        writer.writerow(["quarantined_rows", quarantined_count])
        writer.writerow(["valid_before_dedup", valid_before_dedup])
        writer.writerow(["duplicates_removed", duplicates_removed])
        writer.writerow(["final_cleaned_rows", valid_final_count])
        writer.writerow(["rows_after_zone_joins", enriched_count])
        writer.writerow(["null_passenger_count_retained", null_passengers_retained])
        writer.writerow(["missing_pickup_zone", missing_pu])
        writer.writerow(["missing_dropoff_zone", missing_do])
        for name, _ in rules:
            writer.writerow([f"rule: {name}", rule_counts[name] or 0])

    print(f"Done. Target month: {target_month} | Retained {enriched_count:,}/{raw_count:,} ({retention_pct:.2f}%).")
    print(f"Reports saved to:\n  - {REPORT_TXT}\n  - {REPORT_CSV}")
    spark.stop()


if __name__ == "__main__":
    main()