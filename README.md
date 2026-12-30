# CityRide: Urban Taxi Trip Analytics with PySpark

An end-to-end, local-mode PySpark batch-processing pipeline analyzing **NYC Yellow Taxi trip records** (`yellow_tripdata_2026-01.parquet`) and **Taxi Zone Lookup data** (`taxi_zone_lookup.csv`) to generate operational and customer-usage insights for urban transport planning.

---

## Project Overview

NYC Yellow Cabs are regulated by the New York City Taxi and Limousine Commission (TLC). This project transforms raw monthly trip logs into clean, enriched, and aggregated datasets following a **raw → processed → curated** data-lake pattern:

- **Ingestion & Profiling:** Inspects schemas, row counts, null distributions, and business-logic anomalies across 3.72M+ raw trip records.
- **Cleaning & Quarantine:** Filters invalid records using configurable validation rules, preserves raw traceability by quarantining rejected rows with explicit reasons, and deduplicates exact trips.
- **Enrichment:** Performs a broadcast double join with `taxi_zone_lookup.csv` to attach pickup and drop-off borough/zone descriptions.
- **Analytics & Reporting:** Computes business aggregations, runs Spark SQL queries against temporary views, ranks top pickup zones per borough using window functions, and exports a formatted business report.

---

## Tech Stack

- **Engine:** Apache Spark / PySpark (Local Mode: `local[*]`)
- **Language:** Python 3.x
- **Storage Formats:** Parquet (primary), CSV & JSON (sample/report exports)
- **OS Environment:** Windows (using local `hadoop/bin/` helper binaries for Parquet I/O) or Linux (native POSIX support)

---

## Project Structure

```text
CityRide/
├── data/
│   ├── raw/                        # Original untouched inputs (NYC Taxi Parquet & Zone CSV)
│   ├── processed/                  # Cleaned & enriched Parquet + quarantined rows
│   └── curated/                    # Pre-aggregated Parquet tables & small CSV/JSON samples
│       └── samples/                # 1,000-row CSV/Parquet & JSON comparison outputs
├── src/
│   ├── inspect_raw.py              # Schema, sample, and null-count inspection (Spark UI check)
│   ├── profile_raw_issues.py       # Single-pass raw data quality audit
│   ├── cleaning.py                 # Configurable cleaning, quarantine, dedup & zone joins
│   ├── curate_and_analyze.py       # Aggregations, Spark SQL, window functions & multi-format output
│   └── business_report.py          # Spark SQL business report generator reading from curated/
├── output/
│   └── logs/                       # Audit reports, cleaning reconciliation & business_report.txt
├── hadoop/                         # (Ignored in Git) Local Windows winutils.exe & hadoop.dll
│   └── bin/
├── .gitignore
└── README.md
```

---

## Datasets Used

| File                                         | Description                                  | Size / Volume              |
| :------------------------------------------- | :------------------------------------------- | :------------------------- |
| `./data/raw/yellow_tripdata_2026-01.parquet` | January 2026 NYC Yellow Taxi Trip Records    | 3,724,889 rows, 20 columns |
| `./data/raw/taxi_zone_lookup.csv`            | NYC TLC Taxi Zone ID to Borough/Zone mapping | 265 rows, 4 columns        |

> **Note:** Raw datasets and generated Parquet directories are excluded from version control via `.gitignore` due to file size. Download them directly from the [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) portal and place them in `./data/raw/`.

---

## Key Data Quality Findings (Jan 2026)

From the raw audit report (`./output/logs/raw_data_issues.txt`):

- **Nulls across 5 columns:** `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, and `Airport_fee` each have **1,088,058 nulls (29.21%)**. Rows with null `passenger_count` are **retained** to preserve overall demand, route, and fare insights.
- **Trip anomalies quarantined:** Zero/negative trip distances (`125,738` zero distance), zero-second or negative durations (`45,069` zero-second, `1` negative), extreme outliers (`> 100 mi` or `> 24 hr`), out-of-month pickups (`7` rows), explicit `passenger_count == 0` (`14,787` rows), and negative/zero fares, tips, or totals.

---

## Setup & Installation

### 1. Clone the repository & create a virtual environment

```bash
git clone <your-repo-url>
cd CityRide
python -m venv .venv
```

Activate the environment:

- **Windows (PowerShell):** `.venv\Scripts\Activate.ps1`
- **Linux / macOS:** `source .venv/bin/activate`

Install PySpark:

```bash
pip install pyspark
```

### 2. Windows Only: Hadoop Helper Binaries

On Linux, PySpark writes Parquet natively. On Windows, PySpark's bundled Hadoop `RawLocalFileSystem` requires `winutils.exe` and `hadoop.dll` to handle local file permissions:

1. Download `winutils.exe` and `hadoop.dll` matching your Hadoop version (e.g., Hadoop 3.3.x from `cdarlint/winutils`).
2. Place both files inside `./hadoop/bin/`.
3. The pipeline scripts automatically configure `HADOOP_HOME`, `hadoop.home.dir`, and `PATH` pointing to `./hadoop` before initializing `SparkSession`.

_(Do not commit `hadoop/` to GitHub—add it to `.gitignore`.)_

---

## Running the Pipeline

Execute the scripts in order from the project root:

```bash
# 1. Inspect raw schemas and null counts (opens Spark UI at http://localhost:4040)
python src/inspect_raw.py

# 2. Run the raw data-quality audit (saves reports to output/logs/)
python src/profile_raw_issues.py

# 3. Clean, quarantine invalid rows, deduplicate & join zone lookup -> data/processed/
python src/cleaning.py

# 4. Generate aggregations, Spark SQL views, window rankings & samples -> data/curated/
python src/curate_and_analyze.py

# 5. Generate formatted Spark SQL business report -> output/logs/business_report.txt
python src/business_report.py
```

---

## Outputs Generated

- **`./data/processed/cityride_cleaned.parquet`** — Partitioned, cleaned, and zone-enriched trip records.
- **`./data/processed/cityride_quarantined.parquet`** — Rejected records tagged with a `quarantine_reasons` array.
- **`./data/curated/*.parquet`** — Pre-aggregated tables: `trips_by_zone`, `hourly_demand`, `popular_routes`, `borough_metrics`, `payment_summary`, `ranked_zones_by_borough`, and `top_hours`.
- **`./output/logs/raw_data_issues.txt` & `.csv`** — Full raw data-quality audit summary.
- **`./output/logs/cleaning_report.txt` & `.csv`** — Row-count reconciliation and rule trigger breakdown.
- **`./output/logs/business_report.txt`** — Formatted business questions paired with Spark SQL query results.

---
