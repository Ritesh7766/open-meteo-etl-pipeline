"""Silver: map each city to its nearest forecast grid point.

Author: Ritesh Saha

Open-Meteo snaps each requested location to its model grid, so forecasts come
back with the grid point's coordinates, not the city's. This table links each
city to its nearest grid point, so forecasts can be joined to cities.

Load strategy
-------------
- Full refresh: the table is overwritten on every run.
- Candidates: each grid point is expanded to its H3 cell and neighbours, and
  broadcast-joined to the city's H3 cell, so dim_city is never shuffled.
- Nearest: among the candidates, the grid point with the smallest exact
  distance is kept.
"""

import logging
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from open_meteo.utils import setup_logging

setup_logging()
logger = logging.getLogger(__name__)

target_catalog = sys.argv[1]

spark = SparkSession.builder.getOrCreate()
spark.sql(f"USE CATALOG {target_catalog}")
logger.info("Active catalog: %s", spark.catalog.currentCatalog())

SILVER_FORECAST_TABLE = "open_meteo.silver_hourly_forecast"
CITY_DIM_TABLE = "open_meteo.dim_city"
GRID_MAP_TABLE = "open_meteo.silver_city_grid_map"

RES = 5  # ~12.8 km guaranteed 1-ring radius (covers 3–6 km API grid snap)
K = 1

# 1. Explode the smaller unique grid-locations table (7x) and broadcast it
fc = spark.table(SILVER_FORECAST_TABLE)
locs_c = (
    fc.select(
        F.col("latitude").alias("fc_lat"),
        F.col("longitude").alias("fc_lon"),
    )
    .distinct()
    .withColumn(
        "nbr",
        F.explode(F.expr(f"h3_kring(h3_longlatash3(fc_lon, fc_lat, {RES}), {K})")),
    )
)

# 2. Keep dim_city at 1x rows
city_c = spark.table(CITY_DIM_TABLE).withColumn(
    "cell", F.expr(f"h3_longlatash3(longitude, latitude, {RES})")
)

# 3. Broadcast hash join (zero shuffle on dim_city) + exact distance tie-breaker
nearest = (
    city_c.join(F.broadcast(locs_c), city_c.cell == locs_c.nbr, how="inner")
    .withColumn(
        "distance_km",
        F.expr(
            "st_distancesphere(st_point(longitude, latitude), " "st_point(fc_lon, fc_lat)) / 1000.0"
        ),
    )
    .groupBy("id", "name", "country", "country_id", "latitude", "longitude", "timezone")
    .agg(
        F.min_by(
            F.struct("distance_km", "fc_lat", "fc_lon"),
            "distance_km",
        ).alias("best")
    )
    .select(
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

(nearest.write.format("delta").mode("overwrite").saveAsTable(GRID_MAP_TABLE))
logger.info("Wrote city grid map to %s.%s", target_catalog, GRID_MAP_TABLE)
