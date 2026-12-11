-- =============================================================================
-- silver_city_forecast_latest: the latest forecast fetch of each city.
--
-- Parameters : :source_table  enriched history (silver_city_forecast_enriched)
--              :target_view   view to create (silver_city_forecast_latest)
-- Grain      : one row per city per forecast_time.
-- Load       : none, it is a view. Recreated on every run so the definition
--              stays in sync with this file and picks up new columns.
-- Latest     : per city, only the rows with that city's newest fetched_at.
--              A city missing from the newest fetch keeps its previous one.
-- =============================================================================
CREATE OR REPLACE VIEW IDENTIFIER (:target_view)
COMMENT 'Latest forecast fetch of each city.'
AS
SELECT *
FROM IDENTIFIER (:source_table)
QUALIFY fetched_at = MAX(fetched_at) OVER (PARTITION BY name, country);
