"""Bronze: ingest hourly forecasts from Open-Meteo.

Author: Ritesh Saha

Fetches the next 7 days of hourly forecasts for every city in ``dim_city`` and
appends them to ``bronze_hourly_forecast``.

Ingest strategy
---------------
- Full fetch: every run requests the whole forecast window for all cities.
- Append-only: rows are inserted, never updated or deleted, so each run adds a
  new snapshot stamped with ``fetched_at``.
- Deduplication is left to silver, which keeps the latest ``fetched_at`` per
  location and forecast hour.
"""

import logging
import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from open_meteo.client import fetch_hourly_forecast
from open_meteo.utils import run_sync, setup_logging

setup_logging()
logger = logging.getLogger(__name__)

target_catalog = sys.argv[1]

spark = SparkSession.builder.getOrCreate()
spark.sql(f"USE CATALOG {target_catalog}")
logger.info("Active catalog: %s", spark.catalog.currentCatalog())

CITY_DIM_TABLE = "open_meteo.dim_city"
BRONZE_TABLE = "open_meteo.bronze_hourly_forecast"

BRONZE_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("forecast_time", TimestampType()),
        StructField("temperature_2m", DoubleType()),
        StructField("temperature_2m_unit", StringType()),
        StructField("apparent_temperature", DoubleType()),
        StructField("apparent_temperature_unit", StringType()),
        StructField("precipitation", DoubleType()),
        StructField("precipitation_unit", StringType()),
        StructField("wind_speed_10m", DoubleType()),
        StructField("wind_speed_10m_unit", StringType()),
        StructField("weather_code", IntegerType()),
        StructField("fetched_at", TimestampType()),
    ]
)

# Shape of one API response (HourlyForecastResponse.model_dump())
STAGING_COLUMNS = ", ".join(
    (
        "latitude DOUBLE",
        "longitude DOUBLE",
        "timezone STRING",
        "hourly_units STRUCT<time: STRING, temperature_2m: STRING,"
        " precipitation: STRING, weather_code: STRING,"
        " wind_speed_10m: STRING, apparent_temperature: STRING>",
        "hourly STRUCT<time: ARRAY<TIMESTAMP>, temperature_2m: ARRAY<DOUBLE>,"
        " precipitation: ARRAY<DOUBLE>, weather_code: ARRAY<INT>,"
        " wind_speed_10m: ARRAY<DOUBLE>, apparent_temperature: ARRAY<DOUBLE>>",
    )
)

# Hourly variables exploded into one column each
HOURLY_FIELDS = (
    "temperature_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)

# 1. Fetch forecasts for every city
cities = spark.table(CITY_DIM_TABLE).select("latitude", "longitude").collect()
logger.info("Fetching hourly forecasts for %d cities", len(cities))
forecasts = run_sync(fetch_hourly_forecast(cities))

# 2. One row per location and forecast hour
staging = spark.createDataFrame([f.model_dump() for f in forecasts], STAGING_COLUMNS)

bronze = staging.select(
    "latitude",
    "longitude",
    "hourly_units",
    F.inline_outer(
        F.arrays_zip(
            F.col("hourly.time").alias("forecast_time"),
            *(F.col(f"hourly.{name}").alias(name) for name in HOURLY_FIELDS),
        )
    ),
).select(
    "latitude",
    "longitude",
    "forecast_time",
    "temperature_2m",
    F.col("hourly_units.temperature_2m").alias("temperature_2m_unit"),
    "apparent_temperature",
    F.col("hourly_units.apparent_temperature").alias("apparent_temperature_unit"),
    "precipitation",
    F.col("hourly_units.precipitation").alias("precipitation_unit"),
    "wind_speed_10m",
    F.col("hourly_units.wind_speed_10m").alias("wind_speed_10m_unit"),
    "weather_code",
    F.current_timestamp().alias("fetched_at"),
)

# 3. Append to bronze (columns matched by name)
(DeltaTable.createIfNotExists(spark).tableName(BRONZE_TABLE).addColumns(BRONZE_SCHEMA).execute())

bronze.write.mode("append").saveAsTable(BRONZE_TABLE)
logger.info("Appended forecasts to %s.%s", target_catalog, BRONZE_TABLE)
