import os
from datetime import datetime

# Windows Hadoop helper setup (pointing to <project_root>/hadoop)
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
hadoop_home = os.path.join(project_root, "hadoop")
if os.path.isdir(os.path.join(hadoop_home, "bin")):
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home
    os.environ["PATH"] = os.path.join(hadoop_home, "bin") + ";" + os.environ.get("PATH", "")

import matplotlib
matplotlib.use("Agg")  # Headless backend for saving PNGs without opening GUI windows
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession

CURATED_DIR = "./data/curated"
REPORT_TXT = "./output/logs/business_report.txt"
CHARTS_DIR = "./output/charts"

# Clean blue & slate theme
PRIMARY_BLUE = "#2563EB"
SLATE_DARK = "#1E293B"
SLATE_MUTED = "#64748B"
GRID_COLOR = "#E2E8F0"
PALETTE = ["#1D4ED8", "#2563EB", "#3B82F6", "#60A5FA", "#475569", "#64748B", "#94A3B8"]


def setup_plot_style():
    plt.rcParams.update({
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.8,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.titlecolor": SLATE_DARK,
        "axes.labelcolor": SLATE_DARK,
        "xtick.color": SLATE_MUTED,
        "ytick.color": SLATE_MUTED,
        "font.size": 9,
    })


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


def save_chart(qid, question, pdf):
    """Generate and save a Matplotlib chart tailored to each business question."""
    if pdf.empty:
        return None

    fig, ax = plt.subplots(figsize=(11, 6))
    fig.patch.set_facecolor("white")
    ax.set_facecolor("white")

    if qid == "q1":
        # Top pickup zones (horizontal bar chart)
        data = pdf.sort_values("trip_count", ascending=True)
        labels = data["pickup_zone"].fillna("Unknown") + " (" + data["pickup_borough"].fillna("N/A") + ")"
        ax.barh(labels, data["trip_count"], color=PRIMARY_BLUE)
        ax.set_xlabel("Trip Count")
        ax.grid(axis="x", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax.set_axisbelow(True)

    elif qid == "q2":
        # Demand by pickup hour (vertical bar chart ordered 0..23)
        data = pdf.sort_values("pickup_hour")
        ax.bar(data["pickup_hour"].astype(int), data["trip_count"], color=PRIMARY_BLUE, width=0.75)
        ax.set_xticks(range(0, 24))
        ax.set_xlabel("Pickup Hour (0–23)")
        ax.set_ylabel("Trip Count")
        ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax.set_axisbelow(True)

    elif qid == "q3":
        # Demand by day of week (chronological order)
        day_order = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
        data = pdf.copy()
        data["sort_idx"] = data["day_of_week"].apply(lambda d: day_order.index(d) if d in day_order else 99)
        data = data.sort_values("sort_idx")
        ax.bar(data["day_of_week"], data["trip_count"], color=PRIMARY_BLUE, width=0.6)
        ax.set_xlabel("Day of Week")
        ax.set_ylabel("Trip Count")
        ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax.set_axisbelow(True)

    elif qid == "q4":
        # Top 10 popular routes (horizontal bar chart)
        data = pdf.sort_values("trip_count", ascending=True)
        labels = (
            data["pickup_zone"].fillna("Unknown")
            + "  →  "
            + data["dropoff_zone"].fillna("Unknown")
        )
        ax.barh(labels, data["trip_count"], color=PRIMARY_BLUE)
        ax.set_xlabel("Trip Count")
        ax.grid(axis="x", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax.set_axisbelow(True)

    elif qid == "q5":
        # Avg distance, duration, and total fare by pickup borough (grouped/subplot)
        plt.close(fig)
        fig, axes = plt.subplots(1, 3, figsize=(14, 5))
        fig.patch.set_facecolor("white")
        boroughs = pdf["pickup_borough"].fillna("Unknown").astype(str)

        metrics = [
            ("avg_distance_mi", "Avg Distance (mi)"),
            ("avg_duration_min", "Avg Duration (min)"),
            ("avg_total_amount", "Avg Total Fare ($)"),
        ]
        for sub_ax, (col, label) in zip(axes, metrics):
            sub_ax.bar(boroughs, pdf[col], color=PRIMARY_BLUE, width=0.6)
            sub_ax.set_ylabel(label)
            sub_ax.tick_params(axis="x", rotation=35)
            sub_ax.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.7)
            sub_ax.set_axisbelow(True)
            sub_ax.spines["top"].set_visible(False)
            sub_ax.spines["right"].set_visible(False)

        fig.suptitle(question, fontsize=12, fontweight="bold", color=SLATE_DARK, y=1.02)
        out_path = os.path.join(CHARTS_DIR, f"{qid}.png")
        fig.tight_layout()
        fig.savefig(out_path, dpi=150, bbox_inches="tight")
        plt.close(fig)
        return out_path

    elif qid == "q6":
        # Payment type comparison: trip count & avg tip
        plt.close(fig)
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
        fig.patch.set_facecolor("white")
        labels = "Type " + pdf["payment_type"].astype(str)

        ax1.bar(labels, pdf["trip_count"], color=PRIMARY_BLUE, width=0.6)
        ax1.set_ylabel("Trip Count")
        ax1.set_title("Trip Volume", fontsize=10, color=SLATE_MUTED)
        ax1.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax1.set_axisbelow(True)
        ax1.spines["top"].set_visible(False)
        ax1.spines["right"].set_visible(False)

        ax2.bar(labels, pdf["avg_tip_amount"], color="#475569", width=0.6)
        ax2.set_ylabel("Avg Tip Amount ($)")
        ax2.set_title("Average Tip Amount", fontsize=10, color=SLATE_MUTED)
        ax2.grid(axis="y", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax2.set_axisbelow(True)
        ax2.spines["top"].set_visible(False)
        ax2.spines["right"].set_visible(False)

        fig.suptitle(question, fontsize=12, fontweight="bold", color=SLATE_DARK, y=1.02)
        out_path = os.path.join(CHARTS_DIR, f"{qid}.png")
        fig.tight_layout()
        fig.savefig(out_path, dpi=150, bbox_inches="tight")
        plt.close(fig)
        return out_path

    elif qid == "q7":
        # Top 3 pickup zones within each borough (horizontal bar chart colored by borough)
        data = pdf.sort_values(["pickup_borough", "trip_count"], ascending=[True, True])
        boroughs = data["pickup_borough"].fillna("Unknown").unique().tolist()
        color_map = {b: PALETTE[i % len(PALETTE)] for i, b in enumerate(boroughs)}
        bar_colors = [color_map[b] for b in data["pickup_borough"].fillna("Unknown")]

        labels = (
            data["pickup_borough"].fillna("Unknown")
            + " #" + data["zone_rank"].astype(str)
            + " — " + data["pickup_zone"].fillna("Unknown")
        )
        ax.barh(labels, data["trip_count"], color=bar_colors)
        ax.set_xlabel("Trip Count")
        ax.grid(axis="x", color=GRID_COLOR, linestyle="--", linewidth=0.7)
        ax.set_axisbelow(True)

    # Clean spines and set the exact question as title
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_title(question, pad=14)

    out_path = os.path.join(CHARTS_DIR, f"{qid}.png")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return out_path


def main():
    os.makedirs(os.path.dirname(REPORT_TXT), exist_ok=True)
    os.makedirs(CHARTS_DIR, exist_ok=True)
    setup_plot_style()

    spark = (
        SparkSession.builder
        .appName("CityRide_BusinessReport_FromCurated")
        .master("local[*]")
        .getOrCreate()
    )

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
            "q1",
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
            "q2",
            "Q2. What is the peak demand by pickup hour?",
            """
            SELECT pickup_hour, trip_count, avg_total_amount
            FROM top_hours
            ORDER BY trip_count DESC
            """,
            24,
        ),
        (
            "q3",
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
            "q4",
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
            "q5",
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
            "q6",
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
            "q7",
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
        f.write(f"Charts: {CHARTS_DIR}/\n")
        f.write("=" * 90 + "\n\n")

        for qid, question, query, max_rows in questions:
            result_df = spark.sql(query)
            table_str = format_table(result_df, max_rows=max_rows)
            chart_path = save_chart(qid, question, result_df.limit(max_rows).toPandas())

            f.write(f"{question}\n")
            f.write("-" * 90 + "\n")
            f.write(f"{table_str}\n")
            if chart_path:
                f.write(f"Chart saved: {chart_path}\n")
            f.write("\n")

    print(f"Business report saved to: {REPORT_TXT}")
    print(f"Charts saved to: {CHARTS_DIR}/ (q1.png – q7.png)")
    spark.stop()


if __name__ == "__main__":
    main()