import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("ExploreSparkUI").master("local[*]").getOrCreate()
)

# Run a small workload so the UI tabs have data to display
df = spark.range(1, 1000000).repartition(4)
df.groupBy((df.id % 10).alias("bucket")).count().show()

# Pause the script so localhost:4040 stays open
input("Spark UI is live at http://localhost:4040 — Press Enter to stop...")
spark.stop()
