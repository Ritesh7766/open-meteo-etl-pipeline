"""Silver: map each city to its nearest forecast grid point.

Author: Ritesh Saha

Open-Meteo snaps each requested location to its model grid, so forecasts come
back with the grid point's coordinates, not the city's. This table links each
city to its nearest grid point, so forecasts can be joined to cities.

Load strategy
-------------
- Incremental: reads dim_city's change data feed as a stream; a checkpoint
  records which table versions were processed, so each run maps only new or
  updated cities. The first run maps every existing city.
- Upsert: MERGE on city_id inserts new cities and remaps updated ones.
  Re-running is safe.
- Candidates: grid points of the latest forecast fetch (about one per city),
  expanded to their H3 cell and neighbours and broadcast-joined to each
  city's H3 cell.
- Nearest: among the candidates, the grid point with the smallest exact
  distance is kept.
- A city with no candidate grid point fails the run after the others are
  merged. The checkpoint is not advanced, so it is retried on the next run.
"""

import logging
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from open_meteo.utils import setup_logging

setup_logging()
log = logging.getLogger("open_meteo.grid_map")

RES = 5  # ~12.8 km guaranteed 1-ring radius (covers 3–6 km API grid snap)
K = 1

GRID_MAP_SCHEMA = StructType(
    [
        StructField("city_id", LongType(), False),
        StructField("name", StringType(), False),
        StructField("country", StringType(), False),
        StructField("timezone", StringType(), False),
        StructField("city_lat", DoubleType(), False),
        StructField("city_lon", DoubleType(), False),
        StructField("fc_lat", DoubleType(), False),
        StructField("fc_lon", DoubleType(), False),
        StructField("distance_km", DoubleType(), False),
    ]
)


def latest_grid_points(spark: SparkSession, forecast_table: str) -> DataFrame:
    """Grid points of the latest forecast fetch, one row per H3 neighbour cell.

    Parameters
    ----------
    spark : SparkSession
        Session used to read the forecast table.
    forecast_table : str
        Fully qualified name of silver_hourly_forecast.

    Returns
    -------
    grid_points : DataFrame
        Columns fc_lat, fc_lon and nbr, 7 rows per grid point (its cell and
        the 6 cells around it).
    """
    forecasts = spark.table(forecast_table)
    latest_fetch = forecasts.agg(F.max("fetched_at")).collect()[0][0]
    return (
        forecasts.filter(F.col("fetched_at") == latest_fetch)
        .select(F.col("latitude").alias("fc_lat"), F.col("longitude").alias("fc_lon"))
        .distinct()
        .withColumn(
            "nbr",
            F.explode(F.expr(f"h3_kring(h3_longlatash3(fc_lon, fc_lat, {RES}), {K})")),
        )
    )


def nearest_grid_point(cities: DataFrame, grid_points: DataFrame) -> DataFrame:
    """Match each city to its nearest grid point.

    Parameters
    ----------
    cities : DataFrame
        dim_city rows to map.
    grid_points : DataFrame
        Candidate grid points from latest_grid_points.

    Returns
    -------
    mapped : DataFrame
        One row per city that has a candidate, in GRID_MAP_SCHEMA. Cities with
        no candidate are left out.
    """
    return (
        cities.withColumn("cell", F.expr(f"h3_longlatash3(longitude, latitude, {RES})"))
        .join(F.broadcast(grid_points), F.col("cell") == F.col("nbr"))
        .withColumn(
            "distance_km",
            F.expr(
                "st_distancesphere(st_point(longitude, latitude), st_point(fc_lon, fc_lat))"
                " / 1000.0"
            ),
        )
        .groupBy("id", "name", "country", "timezone", "latitude", "longitude")
        .agg(F.min_by(F.struct("distance_km", "fc_lat", "fc_lon"), "distance_km").alias("best"))
        .select(
            F.col("id").alias("city_id"),
            "name",
            "country",
            "timezone",
            F.col("latitude").alias("city_lat"),
            F.col("longitude").alias("city_lon"),
            "best.fc_lat",
            "best.fc_lon",
            "best.distance_km",
        )
    )


def main() -> None:
    """Map the cities added or changed in dim_city since the last run."""
    catalog = sys.argv[1]
    city_table = f"{catalog}.open_meteo.dim_city"
    forecast_table = f"{catalog}.open_meteo.silver_hourly_forecast"
    grid_map_table = f"{catalog}.open_meteo.silver_city_grid_map"
    checkpoint = f"/Volumes/{catalog}/open_meteo/landing/_checkpoints/silver_city_grid_map/"

    spark = SparkSession.builder.getOrCreate()
    (
        DeltaTable.createIfNotExists(spark)
        .tableName(grid_map_table)
        .addColumns(GRID_MAP_SCHEMA)
        .execute()
    )

    def map_changed_cities(batch: DataFrame, batch_id: int) -> None:
        """Map the new and updated cities of one change-feed batch."""
        if batch.isEmpty():
            return
        session = batch.sparkSession

        # Latest state of each city in this batch; deletes are ignored
        latest_change = Window.partitionBy("id").orderBy(F.col("_commit_version").desc())
        cities = (
            batch.filter(F.col("_change_type").isin("insert", "update_postimage"))
            .withColumn("_rn", F.row_number().over(latest_change))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        mapped = nearest_grid_point(cities, latest_grid_points(session, forecast_table))
        (
            DeltaTable.forName(session, grid_map_table)
            .alias("t")
            .merge(mapped.alias("s"), "t.city_id = s.city_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        # Fail after merging the rest, so the checkpoint is not advanced and
        # these cities are retried on the next run
        unmatched = (
            cities.join(mapped, cities["id"] == mapped["city_id"], "left_anti")
            .select("name", "country")
            .collect()
        )
        if len(unmatched) > 0:
            raise RuntimeError(f"No forecast grid point within range for {unmatched}")

    # Process only the dim_city changes since the last run
    query = (
        spark.readStream.option("readChangeFeed", "true")
        .table(city_table)
        .writeStream.foreachBatch(map_changed_cities)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    for progress in query.recentProgress:
        log.info("Batch %d: %d changed cities", progress["batchId"], progress["numInputRows"])


if __name__ == "__main__":
    main()
