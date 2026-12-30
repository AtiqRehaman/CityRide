import os
import sys

# Helps avoid Python worker path mismatches on Windows
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("WindowsInstallTest")
    .master("local[*]")
    .getOrCreate()
)

df = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"])
df.show()

print("Spark Version:", spark.version)
spark.stop()
