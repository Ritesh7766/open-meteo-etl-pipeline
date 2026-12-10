-- =============================================================================
-- City rankings: scores and ranks cities against each other per period.
-- Shared by the daily and weekly ranking tasks.
--
-- Parameters : :source_table  table to rank (gold_city_daily / gold_city_weekly)
--              :target_table  table to write (..._daily_ranking / ..._weekly_ranking)
-- Grain      : one row per city per period_key.
-- Load       : full refresh (CREATE OR REPLACE), complete periods only.
-- Ranking    : all stats and ranks are computed within one period_key.
-- =============================================================================
CREATE OR REPLACE TABLE IDENTIFIER(:target_table) AS
WITH scored AS (
    SELECT
        -- Keys ---------------------------------------------------------------
        name,
        country,
        period_key,

        -- Metrics the rankings and scores are built on -----------------------
        max_temperature_C,
        mean_temperature_C,
        total_rain_mm,
        peak_rain_intensity_mm_per_h,
        max_wind_speed_10m_ms,
        comfort_score,
        heating_degree_days_c18,
        cooling_degree_days_c18,

        -- Z-scores -----------------------------------------------------------
        --   z = (x - mean of all cities) / std dev of all cities, per period
        --   distance from the period's average city, in standard deviations;
        --   |z| > 2 is unusual. NULL when every city has the same value.
        try_divide(
            mean_temperature_C - avg(mean_temperature_C) OVER p,
            stddev(mean_temperature_C) OVER p
        )                                                   AS z_temperature,
        try_divide(
            total_rain_mm - avg(total_rain_mm) OVER p,
            stddev(total_rain_mm) OVER p
        )                                                   AS z_rain,
        try_divide(
            comfort_score - avg(comfort_score) OVER p,
            stddev(comfort_score) OVER p
        )                                                   AS z_comfort,

        -- Travel score (0-1, higher is better) -------------------------------
        --   score  = 0.5 * comfort + 0.3 * (1 - rain_norm) + 0.2 * (1 - wind_norm)
        --   x_norm = (x - min) / (max - min) across the period's cities;
        --            0 when every city has the same value
        0.5 * comfort_score
        + 0.3 * (
            1 - coalesce(
                try_divide(
                    total_rain_mm - min(total_rain_mm) OVER p,
                    max(total_rain_mm) OVER p - min(total_rain_mm) OVER p
                ),
                0
            )
        )
        + 0.2 * (
            1 - coalesce(
                try_divide(
                    max_wind_speed_10m_ms - min(max_wind_speed_10m_ms) OVER p,
                    max(max_wind_speed_10m_ms) OVER p - min(max_wind_speed_10m_ms) OVER p
                ),
                0
            )
        )                                                   AS travel_score

    FROM IDENTIFIER(:source_table)
    WHERE is_complete
    WINDOW p AS (PARTITION BY period_key)
)

SELECT
    *,

    -- Rankings within each period (1 = top; ties share a rank) ---------------
    rank() OVER (PARTITION BY period_key ORDER BY max_temperature_C DESC)            AS hottest_rank,
    rank() OVER (PARTITION BY period_key ORDER BY total_rain_mm DESC)                AS wettest_rank,
    rank() OVER (PARTITION BY period_key ORDER BY peak_rain_intensity_mm_per_h DESC) AS stormiest_rank,
    rank() OVER (PARTITION BY period_key ORDER BY max_wind_speed_10m_ms DESC)        AS windiest_rank,
    rank() OVER (PARTITION BY period_key ORDER BY comfort_score DESC)                AS most_comfortable_rank,
    rank() OVER (PARTITION BY period_key ORDER BY heating_degree_days_c18 DESC)      AS heating_demand_rank,
    rank() OVER (PARTITION BY period_key ORDER BY cooling_degree_days_c18 DESC)      AS cooling_demand_rank,
    rank() OVER (PARTITION BY period_key ORDER BY travel_score DESC)                 AS travel_rank

FROM scored;