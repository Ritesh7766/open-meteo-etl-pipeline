"""Dimension: load cities into dim_city.

Author: Ritesh Saha

Reads the city files uploaded to the landing volume, geocodes each city and
merges the results into dim_city. Runs whenever a new file lands.

Load strategy
-------------
- Incremental read: Auto Loader reads only files it has not processed before,
  tracked in a checkpoint. Files stay where they were uploaded.
- Incremental upsert: MERGE on id inserts new cities and updates known ones;
  other rows are untouched. Re-running is safe.
- Runs as a batch (trigger availableNow): processes all new files, then stops.
- If a batch fails, the checkpoint is not updated and the next run retries
  the same files.
- Cities removed from the files are not deleted from dim_city.
- Cities with no geocoding match are logged and skipped.
"""

import logging
from itertools import starmap

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from open_meteo.client import geocode_cities
from open_meteo.utils import run_sync

log = logging.getLogger("open_meteo.dim_city")

spark = SparkSession.builder.getOrCreate()

CITY_LANDING_PATH = "/Volumes/workspace/open_meteo/landing/"
# Outside LANDING_PATH, so checkpoint writes do not fire the file arrival trigger
CHECKPOINT_PATH = "/Volumes/workspace/open_meteo/landing/_checkpoints/dim_city/"
CITY_DIM_TABLE = "workspace.open_meteo.dim_city"


# Columns read from the uploaded files; any others are ignored
INPUT_SCHEMA = StructType(
    [
        StructField("name", StringType()),
        StructField("country_code", StringType()),
    ]
)
CITY_SCHEMA = StructType(
    [
        StructField("id", LongType(), False),
        StructField("country_id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("country", StringType(), False),
        StructField("country_code", StringType(), False),
        StructField("timezone", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("elevation", DoubleType(), False),
    ]
)

def merge_new_cities(batch: DataFrame, batch_id: int) -> None:
    """Geocode the cities of one Auto Loader batch and merge them into dim_city.

    Parameters
    ----------
    batch : DataFrame
        The name and country_code rows from the files new in this batch.
    batch_id : int
        Auto Loader's batch number, used for logging.
    """
    rows = batch.collect()
    if len(rows) == 0:
        return
    log.info("Batch %d: geocoding %d rows", batch_id, len(rows))

    # Each Row is (name, country_code), in INPUT_SCHEMA order
    geocode = run_sync(geocode_cities(rows))
    log.info(geocode)
    missing = [city for city, match in geocode.items() if match is None]
    if len(missing) > 0:
        log.warning("No geocoding match for %s", missing)

    # The schema keeps only the dim_city fields of each GeocodingResult
    staging = batch.sparkSession.createDataFrame(
        [match.model_dump() for match in geocode.values() if match is not None],
        CITY_SCHEMA,
    )

    (
        DeltaTable.forName(batch.sparkSession, CITY_DIM_TABLE)
        .alias("t")
        .merge(staging.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

def main() -> None:
    """Load every city file not processed yet into dim_city."""
    spark = SparkSession.builder.getOrCreate()

    (
        DeltaTable.createIfNotExists(spark)
        .tableName(CITY_DIM_TABLE)
        .addColumns(CITY_SCHEMA)
        .execute()
    )

    new_cities = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .schema(INPUT_SCHEMA)
        .load(CITY_LANDING_PATH)
    )

    (
        new_cities.writeStream.foreachBatch(merge_new_cities)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
