import pandas as pd

df = pd.read_parquet("./data/raw/yellow_tripdata_2026-01.parquet")
csv = pd.read_csv("./data/raw/taxi_zone_lookup.csv")

# print(df.head(5))
print("./data/raw/yellow_tripdata_2026-01.parquet")
print(df.info(memory_usage="deep"))

print("./data/raw/taxi_zone_lookup.csv")
print(csv.info(memory_usage='deep'))