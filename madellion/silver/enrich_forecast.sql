-- =============================================================================
-- silver_city_forecast_enriched: hourly forecast per city, enriched.
--
-- Grain   : one row per city per forecast_time.
-- Load    : full refresh (CREATE OR REPLACE) from silver_hourly_forecast.
-- Joins   : forecast grid point -> city (silver_city_grid_map, broadcast);
--           weather_code -> description and category (dim_weather_code).
-- Adds    : hazard flags, local date and hour, lead time and rolling windows.
--           Date and hour columns are in the city's local time.
-- =============================================================================
CREATE OR REPLACE TABLE workspace.open_meteo.silver_city_forecast_enriched
AS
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

    FROM workspace.open_meteo.silver_hourly_forecast AS f
    INNER JOIN workspace.open_meteo.silver_city_grid_map AS m
        ON
            f.latitude = m.fc_lat
            AND f.longitude = m.fc_lon
    LEFT JOIN workspace.open_meteo.dim_weather_code AS d
        ON f.weather_code = d.weather_code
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

    -- Rolling windows, per city in time order --------------------------------
    SUM(precipitation) OVER w3 AS precip_next_3h,
    SUM(precipitation) OVER w24 AS precip_next_24h,
    temperature_2m - LAG(temperature_2m) OVER w AS temp_change_1h,
    MAX(temperature_2m) OVER dy AS day_max_temp,
    MIN(temperature_2m) OVER dy AS day_min_temp

FROM base
WINDOW
    w AS (PARTITION BY name, country ORDER BY forecast_time),
    w3 AS (
        PARTITION BY name, country ORDER BY forecast_time
        ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING
    ),
    w24 AS (
        PARTITION BY name, country ORDER BY forecast_time
        ROWS BETWEEN CURRENT ROW AND 23 FOLLOWING
    ),
    dy AS (PARTITION BY name, country, forecast_date);
