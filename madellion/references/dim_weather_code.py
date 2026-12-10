"""Dimension: load the WMO weather code lookup into dim_weather_code.

Author: Ritesh Saha

Maps each WMO weather code returned by Open-Meteo to a description, a category
and a severity rank. The codes are a fixed standard, so they live in code
(ROWS) rather than in an uploaded file.

Load strategy
-------------
- Creates the table on the first run; later runs leave it as is.
- Upsert: MERGE on weather_code inserts new codes and updates changed ones.
  Unchanged rows are not rewritten, so re-running is safe and cheap.
- Codes removed from ROWS are not deleted from the table.
- severity_rank is our own 0-5 scale (0 = benign, 5 = most severe), not part
  of the WMO standard.
"""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pyspark.sql import functions as F

TABLE = "workspace.open_meteo.dim_weather_code"

# (weather_code, description, category, severity_rank)
ROWS: list[tuple[int, str, str, int]] = [
    (0,  "Clear sky",                     "clear",        0),
    (1,  "Mainly clear",                  "clear",        0),
    (2,  "Partly cloudy",                 "cloudy",       1),
    (3,  "Overcast",                      "cloudy",       1),
    (45, "Fog",                           "fog",          2),
    (48, "Depositing rime fog",           "fog",          3),
    (51, "Light drizzle",                 "drizzle",      1),
    (53, "Moderate drizzle",              "drizzle",      2),
    (55, "Dense drizzle",                 "drizzle",      3),
    (56, "Light freezing drizzle",        "drizzle",      3),
    (57, "Dense freezing drizzle",        "drizzle",      4),
    (61, "Slight rain",                   "rain",         2),
    (63, "Moderate rain",                 "rain",         3),
    (65, "Heavy rain",                    "rain",         4),
    (66, "Light freezing rain",           "rain",         4),
    (67, "Heavy freezing rain",           "rain",         5),
    (71, "Slight snow fall",              "snow",         2),
    (73, "Moderate snow fall",            "snow",         3),
    (75, "Heavy snow fall",               "snow",         4),
    (77, "Snow grains",                   "snow",         2),
    (80, "Slight rain showers",           "rain",         2),
    (81, "Moderate rain showers",         "rain",         3),
    (82, "Violent rain showers",          "rain",         4),
    (85, "Slight snow showers",           "snow",         3),
    (86, "Heavy snow showers",            "snow",         4),
    (95, "Thunderstorm",                  "thunderstorm", 4),
    (96, "Thunderstorm with slight hail", "thunderstorm", 5),
    (99, "Thunderstorm with heavy hail",  "thunderstorm", 5),
]

SCHEMA = StructType(
    [
        StructField("weather_code", IntegerType(), nullable=False),
        StructField("description", StringType(), nullable=False),
        StructField("category", StringType(), nullable=False),
        StructField("severity_rank", IntegerType(), nullable=False),
    ]
)

spark = SparkSession.builder.getOrCreate()

source = spark.createDataFrame(ROWS, SCHEMA)

# Create the table once; a no-op on reruns
(
    DeltaTable.createIfNotExists(spark)
    .tableName(TABLE)
    .addColumns(SCHEMA)
    .comment(
        "WMO weather code lookup as used by Open-Meteo. severity_rank is a 0-5 "
        "judgement scale, not a WMO standard."
    )
    .execute()
)

# Upsert; only rewrite rows whose values changed
changed = (
    (F.col("t.description") != F.col("s.description"))
    | (F.col("t.category") != F.col("s.category"))
    | (F.col("t.severity_rank") != F.col("s.severity_rank"))
)

(
    DeltaTable.forName(spark, TABLE)
    .alias("t")
    .merge(source.alias("s"), F.col("t.weather_code") == F.col("s.weather_code"))
    .whenMatchedUpdateAll(condition=changed)
    .whenNotMatchedInsertAll()
    .execute()
)