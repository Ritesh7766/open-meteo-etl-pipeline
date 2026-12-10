-- =============================================================================
-- gold_city_daily
-- =============================================================================
-- Daily weather summary per city.
--
-- Grain   : one row per city per local forecast date (city timezone).
-- Source  : silver_city_forecast_enriched (one row per city per forecast hour).
--
-- Load strategy
--   Full refresh: CREATE OR REPLACE rebuilds the whole table from silver on
--   every run. It works like truncate + load, but the swap is atomic (readers
--   never see an empty table) and Delta keeps the table history (time travel).
--   Re-running is safe: the same silver input always gives the same table.
--
-- Notes
--   - The first and last forecast days are partial: the forecast window starts
--     and ends at the UTC fetch time, not at local midnight. Filter on
--     is_complete to keep only full days when comparing or summing.
--   - Later columns reuse earlier aliases (lateral column aliases), e.g.
--     frost_day uses min_temperature_C.
-- =============================================================================
CREATE OR REPLACE TABLE workspace.open_meteo.gold_city_daily AS
SELECT
    -- Keys -------------------------------------------------------------------
    --   city identity, timezone, forecast grid point and city coordinates
    --   period_key : the date; rankings compare cities within each period
    name,
    country,
    timezone,
    fc_lat,
    fc_lon,
    city_lat,
    city_lon,
    forecast_date,
    forecast_date                                   AS period_key,

    -- Coverage ---------------------------------------------------------------
    --   hours_covered : hourly rows behind this day
    --   is_complete   : full local day; >= 23 rather than = 24 so that
    --                   daylight-saving days (23 or 25 hours) are kept
    --   is_weekend    : the local date is a Saturday or Sunday
    count(*)                                        AS hours_covered,
    count(*) >= 23                                  AS is_complete,
    dayofweek(forecast_date) IN (1, 7)              AS is_weekend,

    -- Temperature (°C) -------------------------------------------------------
    --   daily extremes and mean of the 2 m air temperature
    max(temperature_2m)                             AS max_temperature_C,
    min(temperature_2m)                             AS min_temperature_C,
    avg(temperature_2m)                             AS mean_temperature_C,

    -- Feels-like (°C) --------------------------------------------------------
    --   apparent temperature, accounting for humidity and wind
    max(apparent_temperature)                       AS feels_like_max_C,
    min(apparent_temperature)                       AS feels_like_min_C,

    -- Precipitation ----------------------------------------------------------
    --   daily total, number of wet hours, heaviest hourly rate
    round(sum(precipitation), 1)                    AS total_rain_mm,
    count_if(precipitation > 0)                     AS rainy_hours,
    max(precipitation)                              AS peak_rain_intensity_mm_per_h,

    -- Wind (m/s) -------------------------------------------------------------
    --   10 m wind speed, daily peak and mean
    max(wind_speed_10m)                             AS max_wind_speed_10m_ms,
    avg(wind_speed_10m)                             AS mean_wind_speed_10m_ms,

    -- Conditions -------------------------------------------------------------
    --   weather category seen in the most hours of the day
    mode(weather_category)                          AS most_frequent_weather_category,

    -- Extreme hours ----------------------------------------------------------
    --   freezing     : air temperature <= 0 °C
    --   extreme heat : feels-like temperature >= 40 °C
    count_if(temperature_2m <= 0)                   AS freezing_hours,
    count_if(apparent_temperature >= 40)            AS extreme_heat_hours,

    -- Day flags --------------------------------------------------------------
    --   frost day      : minimum temperature <= 0 °C
    --   heavy rain day : total precipitation >= 25 mm
    min_temperature_C <= 0                          AS frost_day,
    total_rain_mm >= 25                             AS heavy_rain_day,

    -- Degree days (°C·day), base 18 °C ---------------------------------------
    --   HDD = max(0, 18 - mean temperature)   heating demand
    --   CDD = max(0, mean temperature - 18)   cooling demand
    greatest(0, 18 - mean_temperature_C)            AS heating_degree_days_c18,
    greatest(0, mean_temperature_C - 18)            AS cooling_degree_days_c18,

    -- Outdoor comfort, local daytime 08:00-22:00 ------------------------------
    --   comfortable hour : daytime, feels-like 18-26 °C, no rain,
    --                      wind <= 8 m/s
    --   comfort_score    : comfortable hours / daytime hours, 0 to 1;
    --                      null when the day has no daytime hours
    count_if(forecast_hour BETWEEN 8 AND 21)        AS daytime_hours,
    count_if(
        forecast_hour BETWEEN 8 AND 21
        AND apparent_temperature BETWEEN 18 AND 26
        AND precipitation = 0
        AND wind_speed_10m <= 8
    )                                               AS comfortable_hours,
    try_divide(comfortable_hours, daytime_hours)    AS comfort_score

FROM workspace.open_meteo.silver_city_forecast_enriched
GROUP BY
    name,
    country,
    timezone,
    fc_lat,
    fc_lon,
    city_lat,
    city_lon,
    forecast_date;