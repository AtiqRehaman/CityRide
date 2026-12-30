import os
from datetime import datetime

# Windows Hadoop helper setup (pointing to <project_root>/hadoop)
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
hadoop_home = os.path.join(project_root, "hadoop")
if os.path.isdir(os.path.join(hadoop_home, "bin")):
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home
    os.environ["PATH"] = os.path.join(hadoop_home, "bin") + ";" + os.environ.get("PATH", "")

from pyspark.sql import SparkSession

CURATED_DIR = "./data/curated"
REPORT_TXT = "./output/logs/business_report.txt"


def format_table(df, max_rows=20):
    """Capture Spark DataFrame rows as a clean ASCII table string."""
    cols = df.columns
    rows = [[str(val) if val is not None else "NULL" for val in r] for r in df.limit(max_rows).collect()]

    if not rows:
        return "(No rows returned)"

    col_widths = [len(c) for c in cols]
    for r in rows:
        for i, val in enumerate(r):
            if len(val) > col_widths[i]:
                col_widths[i] = len(val)

    def make_line(sep_char="-", corner="+"):
        return corner + corner.join(sep_char * (w + 2) for w in col_widths) + corner

    def make_row(values):
        return "| " + " | ".join(val.ljust(col_widths[i]) for i, val in enumerate(values)) + " |"

    lines = [make_line(), make_row(cols), make_line()]
    for r in rows:
        lines.append(make_row(r))
    lines.append(make_line())

    return "\n".join(lines)


def main():
    os.makedirs(os.path.dirname(REPORT_TXT), exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("CityRide_BusinessReport_FromCurated")
        .master("local[*]")
        .getOrCreate()
    )

    # Register curated Parquet datasets as Spark SQL views
    curated_tables = {
        "trips_by_zone": f"{CURATED_DIR}/trips_by_zone.parquet",
        "hourly_demand": f"{CURATED_DIR}/hourly_demand.parquet",
        "popular_routes": f"{CURATED_DIR}/popular_routes.parquet",
        "borough_metrics": f"{CURATED_DIR}/borough_metrics.parquet",
        "payment_summary": f"{CURATED_DIR}/payment_summary.parquet",
        "ranked_zones": f"{CURATED_DIR}/ranked_zones_by_borough.parquet",
        "top_hours": f"{CURATED_DIR}/top_hours.parquet",
    }

    for view_name, path in curated_tables.items():
        spark.read.parquet(path).createOrReplaceTempView(view_name)

    questions = [
        (
            "Q1. What are the trip counts by pickup borough and top pickup zones?",
            """
            SELECT pickup_borough, pickup_zone, trip_count
            FROM trips_by_zone
            ORDER BY trip_count DESC
            LIMIT 15
            """,
            15,
        ),
        (
            "Q2. What is the peak demand by pickup hour?",
            """
            SELECT pickup_hour, trip_count, avg_total_amount
            FROM top_hours
            ORDER BY trip_count DESC
            """,
            24,
        ),
        (
            "Q3. How does trip demand vary by day of week?",
            """
            SELECT day_of_week, SUM(trip_count) AS trip_count
            FROM hourly_demand
            GROUP BY day_of_week
            ORDER BY trip_count DESC
            """,
            7,
        ),
        (
            "Q4. What are the top 10 pickup-to-drop-off zone pairs (popular routes)?",
            """
            SELECT
                pickup_borough, pickup_zone,
                dropoff_borough, dropoff_zone,
                trip_count, avg_distance_mi, avg_duration_min, avg_total_amount
            FROM popular_routes
            ORDER BY trip_count DESC
            LIMIT 10
            """,
            10,
        ),
        (
            "Q5. What are the average distance, duration, and total fare by pickup borough?",
            """
            SELECT
                pickup_borough, trip_count,
                avg_distance_mi, avg_duration_min, avg_total_amount
            FROM borough_metrics
            ORDER BY trip_count DESC
            """,
            10,
        ),
        (
            "Q6. How do trip volume, average fare, tips, and revenue compare by payment type?",
            """
            SELECT
                payment_type, trip_count,
                avg_total_amount, avg_tip_amount, total_revenue
            FROM payment_summary
            ORDER BY trip_count DESC
            """,
            10,
        ),
        (
            "Q7. What are the top 3 pickup zones within each borough (Window Function)?",
            """
            SELECT pickup_borough, zone_rank, pickup_zone, trip_count
            FROM ranked_zones
            WHERE zone_rank <= 3
            ORDER BY pickup_borough, zone_rank
            """,
            30,
        ),
    ]

    with open(REPORT_TXT, "w", encoding="utf-8") as f:
        f.write("CITYRIDE BUSINESS REPORT (FROM CURATED LAYER)\n")
        f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"Source: {CURATED_DIR}/\n")
        f.write("=" * 90 + "\n\n")

        for question, query, max_rows in questions:
            result_df = spark.sql(query)
            table_str = format_table(result_df, max_rows=max_rows)
            f.write(f"{question}\n")
            f.write("-" * 90 + "\n")
            f.write(f"{table_str}\n\n")

    print(f"Business report saved to: {REPORT_TXT}")
    spark.stop()


if __name__ == "__main__":
    main()