"""Silver: validate the hourly forecasts, incrementally.

Author: Ritesh Saha

Reads only the bronze rows added since the last run and splits them into valid
rows (silver) and rows that fail the range checks (rejects).

Load strategy
-------------
- Incremental: bronze is read as a stream; a checkpoint records which bronze
  versions were processed, so each run handles only new fetches.
- Append-only, no dedup: every fetch is kept, so silver holds the full history
  of forecast revisions. "Latest" is derived downstream with a view.
- Validation: out-of-range or missing values go to the rejects table instead
  of being dropped.
- Completeness: logs a warning if the latest fetch of a location does not
  have the expected 168 hours (7 days x 24).
- Runs as a batch (trigger availableNow): processes all new rows, then stops.
"""

import logging
import sys

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from open_meteo.utils import setup_logging

setup_logging()
log = logging.getLogger("open_meteo.silver")

EXPECTED_HOURS = 168  # 7 forecast days x 24 hours


def is_valid() -> Column:
    """True for rows that pass every range check; NULL in any check is invalid."""
    return F.coalesce(
        F.col("temperature_2m").between(-90, 60)
        & F.col("apparent_temperature").between(-100, 70)
        & (F.col("precipitation") >= 0)
        & (F.col("wind_speed_10m") >= 0)
        & F.col("weather_code").isNotNull(),
        F.lit(False),
    )


def main() -> None:
    """Append the new bronze rows to silver and rejects."""
    catalog = sys.argv[1]
    bronze_table = f"{catalog}.open_meteo.bronze_hourly_forecast"
    silver_table = f"{catalog}.open_meteo.silver_hourly_forecast"
    rejects_table = f"{catalog}.open_meteo.silver_hourly_forecast_rejects"
    checkpoint = f"/Volumes/{catalog}/open_meteo/landing/_checkpoints/silver_hourly_forecast/"

    spark = SparkSession.builder.getOrCreate()

    def split_valid_and_rejects(batch: DataFrame, batch_id: int) -> None:
        """Append the valid rows of one batch to silver, the rest to rejects."""
        batch.filter(is_valid()).write.mode("append").saveAsTable(silver_table)
        batch.filter(~is_valid()).write.mode("append").saveAsTable(rejects_table)

    # 1. Process only the bronze rows added since the last run
    query = (
        spark.readStream.table(bronze_table)
        .writeStream.foreachBatch(split_valid_and_rejects)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    for progress in query.recentProgress:
        log.info("Batch %d: %d rows", progress["batchId"], progress["numInputRows"])

    # 2. Warn if the latest fetch of a location is missing hours
    bronze = spark.table(bronze_table)
    latest_fetch = bronze.agg(F.max("fetched_at")).collect()[0][0]
    incomplete = (
        bronze.filter(F.col("fetched_at") == latest_fetch)
        .groupBy("latitude", "longitude")
        .agg(F.count("*").alias("hours"))
        .filter(F.col("hours") != EXPECTED_HOURS)
        .collect()
    )
    if len(incomplete) > 0:
        log.warning("Latest fetch has unexpected hour counts: %s", incomplete)


if __name__ == "__main__":
    main()
