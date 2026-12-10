"""Silver: clean and deduplicate the hourly forecasts.

Author: Ritesh Saha

Keeps the latest fetch of each city-hour from bronze and splits it into valid
rows (silver) and rows that fail the range checks (rejects).

Load strategy
-------------
- Full refresh: both tables are overwritten from bronze on every run.
- Dedup: one row per latitude, longitude and forecast_time, from the latest
  fetched_at.
- Validation: out-of-range or missing values go to the rejects table instead
  of being dropped.
- Completeness: logs a warning for any fetch that does not have the expected
  168 hours (7 days x 24).
"""

import logging
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from open_meteo.utils import setup_logging

setup_logging()
log = logging.getLogger("open_meteo.silver")

target_catalog = sys.argv[1]

spark = SparkSession.builder.getOrCreate()
spark.sql(f"USE CATALOG {target_catalog}")
log.info("Active catalog: %s", spark.catalog.currentCatalog())

BRONZE_TABLE = "open_meteo.bronze_hourly_forecast"
SILVER_TABLE = "open_meteo.silver_hourly_forecast"
REJECTS_TABLE = "open_meteo.silver_hourly_forecast_rejects"

EXPECTED_HOURS = 168  # 7 forecast days x 24 hours

# NULL in any check makes the row invalid
IS_VALID = F.coalesce(
    F.col("temperature_2m").between(-90, 60)
    & F.col("apparent_temperature").between(-100, 70)
    & (F.col("precipitation") >= 0)
    & (F.col("wind_speed_10m") >= 0)
    & F.col("weather_code").isNotNull(),
    F.lit(False),
)

bronze = spark.table(BRONZE_TABLE)

# 1. Keep the latest fetch of each city-hour
latest_first = Window.partitionBy("latitude", "longitude", "forecast_time").orderBy(
    F.col("fetched_at").desc()
)
deduped = (
    bronze.withColumn("_rn", F.row_number().over(latest_first))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# 2. Split into valid rows and rejects
deduped.filter(IS_VALID).write.mode("overwrite").saveAsTable(SILVER_TABLE)
deduped.filter(~IS_VALID).write.mode("overwrite").saveAsTable(REJECTS_TABLE)

# 3. Warn about fetches with missing or extra hours
incomplete = (
    bronze.groupBy("latitude", "longitude", "fetched_at")
    .agg(F.count("*").alias("hours"))
    .filter(F.col("hours") != EXPECTED_HOURS)
    .collect()
)
if len(incomplete) > 0:
    log.warning("Fetches with unexpected hour counts: %s", incomplete)
