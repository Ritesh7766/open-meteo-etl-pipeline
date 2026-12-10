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
COMMENT 'Hourly forecast per city with weather-code lookup, flags, lead time and rolling columns. Grain: city x forecast_time. Date and hour columns are in the city''s local time.'
AS
WITH base AS (
    SELECT /*+ BROADCAST(m) */
        f.* EXCEPT (latitude, longitude),
        m.*,
        d.description                                           AS weather_description,
        d.category                                              AS weather_category,

        -- Difference ---------------------------------------------------------
        round(f.apparent_temperature - f.temperature_2m, 1)     AS feels_like_delta,

        -- Hazard flags (own thresholds) --------------------------------------
        f.precipitation > 0                                     AS is_precipitating,
        f.precipitation >= 7.6                                  AS is_heavy_rain,    -- mm/h
        f.temperature_2m <= 0                                   AS is_freezing,
        f.apparent_temperature >= 40                            AS is_extreme_heat,
        f.wind_speed_10m >= 13.9                                AS is_high_wind,     -- m/s (50 km/h)

        -- Local time parts ---------------------------------------------------
        date(from_utc_timestamp(f.forecast_time, m.timezone))   AS forecast_date,
        hour(from_utc_timestamp(f.forecast_time, m.timezone))   AS forecast_hour,
        dayofweek(from_utc_timestamp(f.forecast_time, m.timezone)) IN (1, 7)
                                                                AS is_weekend,

        -- Lead time: hours between the fetch and the forecast hour -----------
        (unix_timestamp(f.forecast_time) - unix_timestamp(f.fetched_at)) / 3600.0
                                                                AS lead_hours

    FROM workspace.open_meteo.silver_hourly_forecast AS f
    INNER JOIN workspace.open_meteo.silver_city_grid_map AS m
        ON f.latitude = m.fc_lat
        AND f.longitude = m.fc_lon
    LEFT JOIN workspace.open_meteo.dim_weather_code AS d
        ON f.weather_code = d.weather_code
)

SELECT
    *,

    -- Rolling windows, per city in time order --------------------------------
    sum(precipitation) OVER w3                                  AS precip_next_3h,
    sum(precipitation) OVER w24                                 AS precip_next_24h,
    temperature_2m - lag(temperature_2m) OVER w                 AS temp_change_1h,
    max(temperature_2m) OVER dy                                 AS day_max_temp,
    min(temperature_2m) OVER dy                                 AS day_min_temp

FROM base
WINDOW
    w   AS (PARTITION BY name, country ORDER BY forecast_time),
    w3  AS (PARTITION BY name, country ORDER BY forecast_time
            ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING),
    w24 AS (PARTITION BY name, country ORDER BY forecast_time
            ROWS BETWEEN CURRENT ROW AND 23 FOLLOWING),
    dy  AS (PARTITION BY name, country, forecast_date);