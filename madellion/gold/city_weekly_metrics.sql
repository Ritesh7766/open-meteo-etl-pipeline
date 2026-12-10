-- =============================================================================
-- gold_city_weekly
-- =============================================================================
-- Weather outlook per city over the forecast week.
--
-- Grain   : one row per city.
-- Source  : gold_city_daily, complete days only (is_complete).
--
-- Load strategy
--   Full refresh: CREATE OR REPLACE rebuilds the whole table from
--   gold_city_daily on every run. It works like truncate + load, but the swap
--   is atomic (readers never see an empty table) and Delta keeps the table
--   history (time travel). Re-running is safe. Must run after gold_city_daily.
--
-- Notes
--   - Metric columns share their names with gold_city_daily, so both tables
--     can be ranked with the same query. Here each column describes the whole
--     week, e.g. max_temperature_C is the week's highest temperature.
--   - Where an alias matches a gold_city_daily column (comfort_score,
--     total_rain_mm, ...), a later reference to that name reads the daily
--     column, not the weekly alias: source columns take precedence over
--     lateral column aliases. best_outdoor_day relies on this.
-- =============================================================================
CREATE OR REPLACE TABLE workspace.open_meteo.gold_city_weekly AS
SELECT
    -- Keys and coverage ------------------------------------------------------
    --   period_key  : one value for all cities, so rankings compare every
    --                 city with every other
    --   is_complete : always true, since only complete days are aggregated
    name,
    country,
    timezone,
    'forecast_week'                                         AS period_key,
    true                                                    AS is_complete,
    count(*)                                                AS days_covered,
    min(forecast_date)                                      AS week_start,
    max(forecast_date)                                      AS week_end,

    -- Temperature (°C) -------------------------------------------------------
    --   trend       : slope of daily mean temperature vs date, °C per day
    --                 (> 0 warming, < 0 cooling)
    --   variability : standard deviation of the daily mean temperature
    max(max_temperature_C)                                  AS max_temperature_C,
    min(min_temperature_C)                                  AS min_temperature_C,
    avg(mean_temperature_C)                                 AS mean_temperature_C,
    regr_slope(mean_temperature_C, unix_date(forecast_date)) AS temperature_trend_C_per_day,
    stddev(mean_temperature_C)                              AS temperature_variability_C,

    -- Precipitation ----------------------------------------------------------
    --   rainy day   : daily total >= 1 mm
    --   wettest day : date with the highest daily total
    round(sum(total_rain_mm), 1)                            AS total_rain_mm,
    count_if(total_rain_mm >= 1)                            AS rainy_days,
    max_by(forecast_date, total_rain_mm)                    AS wettest_day,
    max(total_rain_mm)                                      AS wettest_day_rain_mm,
    max(peak_rain_intensity_mm_per_h)                       AS peak_rain_intensity_mm_per_h,

    -- Hazards ----------------------------------------------------------------
    --   hot day : daily max temperature >= 35 °C
    --   frost / heavy rain days and extreme hours come from gold_city_daily
    count_if(max_temperature_C >= 35)                       AS hot_days,
    count_if(frost_day)                                     AS frost_days,
    count_if(heavy_rain_day)                                AS heavy_rain_days,
    sum(freezing_hours)                                     AS freezing_hours,
    sum(extreme_heat_hours)                                 AS extreme_heat_hours,
    max(max_wind_speed_10m_ms)                              AS max_wind_speed_10m_ms,

    -- Degree days (°C·day), base 18 °C ---------------------------------------
    --   weekly heating / cooling demand: sum of the daily values
    sum(heating_degree_days_c18)                            AS heating_degree_days_c18,
    sum(cooling_degree_days_c18)                            AS cooling_degree_days_c18,

    -- Outdoor comfort --------------------------------------------------------
    --   comfort_score    : comfortable hours / daytime hours over the week
    --   best_outdoor_day : date with the highest daily comfort score
    --   weekend_vs_weekday_comfort : weekend minus weekday mean daily score;
    --                      > 0 means the weekend is nicer, null if the week
    --                      has no complete weekend day or no weekday
    try_divide(sum(comfortable_hours), sum(daytime_hours))  AS comfort_score,
    max_by(forecast_date, comfort_score)                    AS best_outdoor_day,
    avg(comfort_score) FILTER (WHERE is_weekend)
        - avg(comfort_score) FILTER (WHERE NOT is_weekend)  AS weekend_vs_weekday_comfort,

    -- Conditions -------------------------------------------------------------
    --   most common daily weather category over the week
    mode(most_frequent_weather_category)                    AS most_frequent_weather_category

FROM workspace.open_meteo.gold_city_daily
WHERE is_complete
GROUP BY
    name,
    country,
    timezone;