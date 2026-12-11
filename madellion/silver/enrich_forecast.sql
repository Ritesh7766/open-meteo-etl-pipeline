-- =============================================================================
-- silver_city_forecast_enriched: hourly forecast per city, enriched.
--
-- Grain   : one row per city per forecast_time per fetch (fetched_at).
-- Load    : incremental append. Only silver rows fetched after the latest
--           fetched_at already in the table are processed (watermark).
--           The first run, on an empty table, processes all of silver.
-- Joins   : forecast grid point -> city (silver_city_grid_map, broadcast);
--           weather_code -> description and category (dim_weather_code).
-- Adds    : hazard flags, local date and hour, lead time and rolling windows.
--           Date and hour columns are in the city's local time. Windows are
--           computed per fetch, so different fetches never mix.
-- =============================================================================
CREATE TABLE IF NOT EXISTS IDENTIFIER (:target_table) (
    forecast_time TIMESTAMP,
    fetched_at TIMESTAMP,
    weather_code BIGINT,
    temperature_2m DOUBLE,
    apparent_temperature DOUBLE,
    precipitation DOUBLE,
    wind_speed_10m DOUBLE,
    name STRING,
    country STRING,
    timezone STRING,
    city_lat DOUBLE,
    city_lon DOUBLE,
    fc_lat DOUBLE,
    fc_lon DOUBLE,
    distance_km DOUBLE,
    weather_description STRING,
    weather_category STRING,
    feels_like_delta DOUBLE,
    is_precipitating BOOLEAN,
    is_heavy_rain BOOLEAN,
    is_freezing BOOLEAN,
    is_extreme_heat BOOLEAN,
    is_high_wind BOOLEAN,
    forecast_date DATE,
    forecast_hour INT,
    is_weekend BOOLEAN,
    lead_hours DOUBLE,
    precip_next_3h DOUBLE,
    precip_next_24h DOUBLE,
    temp_change_1h DOUBLE,
    day_max_temp DOUBLE,
    day_min_temp DOUBLE
);

INSERT INTO IDENTIFIER (:target_table)
WITH base AS (
    SELECT /*+ BROADCAST (m) */
        -- Forecast metrics (silver_hourly_forecast) --------------------------
        f.forecast_time,
        f.fetched_at,
        f.weather_code,
        f.temperature_2m,
        f.apparent_temperature,
        f.precipitation,
        f.wind_speed_10m,

        -- City & grid attributes (silver_city_grid_map) ----------------------
        m.name,
        m.country,
        m.timezone,
        m.city_lat,
        m.city_lon,
        m.fc_lat,
        m.fc_lon,
        m.distance_km,

        -- Weather code lookup (dim_weather_code) -----------------------------
        d.description AS weather_description,
        d.category AS weather_category,

        -- Difference ---------------------------------------------------------
        ROUND(f.apparent_temperature - f.temperature_2m, 1) AS feels_like_delta,

        -- Hazard flags (own thresholds) --------------------------------------
        f.precipitation > 0 AS is_precipitating,
        f.precipitation >= 7.6 AS is_heavy_rain,    -- mm/h
        f.temperature_2m <= 0 AS is_freezing,
        f.apparent_temperature >= 40 AS is_extreme_heat,
        f.wind_speed_10m >= 13.9 AS is_high_wind,     -- m/s (50 km/h)

        -- Local time parts ---------------------------------------------------
        DATE(FROM_UTC_TIMESTAMP(f.forecast_time, m.timezone)) AS forecast_date,
        HOUR(FROM_UTC_TIMESTAMP(f.forecast_time, m.timezone)) AS forecast_hour,
        DAYOFWEEK(FROM_UTC_TIMESTAMP(f.forecast_time, m.timezone)) IN (1, 7)
        AS is_weekend,

        -- Lead time: hours between the fetch and the forecast hour -----------
        (UNIX_TIMESTAMP(f.forecast_time) - UNIX_TIMESTAMP(f.fetched_at)) / 3600.0
        AS lead_hours

    FROM IDENTIFIER (:forecast_table) AS f
    INNER JOIN IDENTIFIER (:grid_map_table) AS m
        ON
            f.latitude = m.fc_lat
            AND f.longitude = m.fc_lon
    LEFT JOIN IDENTIFIER (:weather_code_table) AS d
        ON f.weather_code = d.weather_code

    -- Watermark: only fetches newer than the latest already loaded -----------
    WHERE f.fetched_at > (
        SELECT COALESCE(MAX(t.fetched_at), TIMESTAMP '1970-01-01')
        FROM IDENTIFIER (:target_table) AS t
    )
)

SELECT
    -- Forecast metrics -------------------------------------------------------
    forecast_time,
    fetched_at,
    weather_code,
    temperature_2m,
    apparent_temperature,
    precipitation,
    wind_speed_10m,

    -- City & grid attributes -------------------------------------------------
    name,
    country,
    timezone,
    city_lat,
    city_lon,
    fc_lat,
    fc_lon,
    distance_km,

    -- Enriched columns -------------------------------------------------------
    weather_description,
    weather_category,
    feels_like_delta,
    is_precipitating,
    is_heavy_rain,
    is_freezing,
    is_extreme_heat,
    is_high_wind,
    forecast_date,
    forecast_hour,
    is_weekend,
    lead_hours,

    -- Rolling windows, per city and fetch in time order ----------------------
    SUM(precipitation) OVER w3 AS precip_next_3h,
    SUM(precipitation) OVER w24 AS precip_next_24h,
    temperature_2m - LAG(temperature_2m) OVER w AS temp_change_1h,
    MAX(temperature_2m) OVER dy AS day_max_temp,
    MIN(temperature_2m) OVER dy AS day_min_temp

FROM base
WINDOW
    w AS (PARTITION BY name, country, fetched_at ORDER BY forecast_time),
    w3 AS (
        PARTITION BY name, country, fetched_at ORDER BY forecast_time
        ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING
    ),
    w24 AS (
        PARTITION BY name, country, fetched_at ORDER BY forecast_time
        ROWS BETWEEN CURRENT ROW AND 23 FOLLOWING
    ),
    dy AS (PARTITION BY name, country, fetched_at, forecast_date);
