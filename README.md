# Open-Meteo ETL Pipeline

End-to-end weather data pipeline on **Databricks** (PySpark, Delta Lake, Unity Catalog, Serverless SQL Warehouse, and Databricks Asset Bundles). It ingests 7-day hourly forecasts from the Open-Meteo API, validates and enriches forecast history, maps cities to model grid points with H3 geospatial indexing, and builds daily and weekly city weather metrics and rankings across `open_meteo_dev` and `open_meteo_prod`.

---

## Pipeline DAG & Event Flow

<svg viewBox="0 0 960 360" width="100%" xmlns="http://www.w3.org/2000/svg">
  <rect x="0" y="0" width="960" height="360" rx="12" fill="#0d1117" stroke="#30363d" stroke-width="1.5"/>
  <text x="20" y="28" fill="#f0f6fc" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="13" font-weight="700">METEO-WEATHER-FORECAST-ETL • LIVE DAG FLOW</text>
  <text x="940" y="28" fill="#8b949e" font-family="ui-monospace, monospace" font-size="11" text-anchor="end">Cron 00:00 UTC + Table Update Trigger</text>

  <!-- Event-driven Reference Row -->
  <rect x="20" y="46" width="920" height="58" rx="8" fill="#161b22" stroke="#30363d"/>
  <text x="34" y="64" fill="#8b949e" font-family="ui-monospace, monospace" font-size="10" font-weight="700">EVENT-DRIVEN DIMENSIONS</text>

  <rect x="34" y="71" width="150" height="24" rx="4" fill="#21262d" stroke="#a78bfa" stroke-opacity="0.6"/>
  <text x="109" y="87" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="10" text-anchor="middle">Landing Parquet (65s)</text>

  <line x1="184" y1="83" x2="224" y2="83" stroke="#a78bfa" stroke-width="1.5"/>
  <circle cy="83" r="3.5" fill="#a78bfa">
    <animate attributeName="cx" values="184;224" dur="1.5s" repeatCount="indefinite"/>
  </circle>

  <rect x="224" y="71" width="186" height="24" rx="4" fill="#a78bfa" fill-opacity="0.15" stroke="#a78bfa"/>
  <text x="317" y="87" fill="#d2a8ff" font-family="ui-monospace, monospace" font-size="10" font-weight="700" text-anchor="middle">dim_city (Auto Loader MERGE)</text>

  <line x1="410" y1="83" x2="458" y2="83" stroke="#a78bfa" stroke-width="1.5" stroke-dasharray="4 3"/>
  <circle cy="83" r="3.5" fill="#a78bfa">
    <animate attributeName="cx" values="410;458" dur="1.5s" begin="0.5s" repeatCount="indefinite"/>
  </circle>

  <rect x="458" y="71" width="212" height="24" rx="4" fill="#21262d" stroke="#a78bfa" stroke-opacity="0.6"/>
  <text x="564" y="87" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="10" text-anchor="middle">table_update trigger -&gt; ETL Job</text>

  <rect x="706" y="71" width="220" height="24" rx="4" fill="#a78bfa" fill-opacity="0.15" stroke="#a78bfa"/>
  <text x="816" y="87" fill="#d2a8ff" font-family="ui-monospace, monospace" font-size="10" font-weight="700" text-anchor="middle">dim_weather_code (Static MERGE)</text>

  <!-- Main ETL DAG Edges -->
  <!-- Bronze -> Validate -->
  <line x1="150" y1="168" x2="180" y2="168" stroke="#30363d" stroke-width="2"/>
  <circle cy="168" r="3.5" fill="#f59e0b">
    <animate attributeName="cx" values="150;180" dur="1.4s" repeatCount="indefinite"/>
  </circle>

  <!-- Validate -> Enrich (direct) -->
  <line x1="318" y1="168" x2="366" y2="168" stroke="#30363d" stroke-width="2"/>
  <circle cy="168" r="3.5" fill="#38bdf8">
    <animate attributeName="cx" values="318;366" dur="1.4s" begin="0.2s" repeatCount="indefinite"/>
  </circle>

  <!-- Validate -> Map Grid (branch down) -->
  <path d="M 249 204 L 249 252" fill="none" stroke="#30363d" stroke-width="2"/>
  <circle cx="249" r="3.5" fill="#38bdf8">
    <animate attributeName="cy" values="204;252" dur="1.4s" begin="0.2s" repeatCount="indefinite"/>
  </circle>

  <!-- Map Grid -> Enrich (branch up) -->
  <path d="M 332 288 L 436 288 L 436 204" fill="none" stroke="#30363d" stroke-width="2"/>
  <circle r="3.5" fill="#38bdf8">
    <animateMotion dur="1.8s" begin="0.5s" repeatCount="indefinite" path="M 332 288 L 436 288 L 436 204"/>
  </circle>

  <!-- Enrich -> Latest View -->
  <line x1="506" y1="168" x2="536" y2="168" stroke="#30363d" stroke-width="2"/>
  <circle cy="168" r="3.5" fill="#38bdf8">
    <animate attributeName="cx" values="506;536" dur="1.4s" begin="0.7s" repeatCount="indefinite"/>
  </circle>

  <!-- Latest View -> Gold Daily -->
  <line x1="664" y1="168" x2="694" y2="168" stroke="#30363d" stroke-width="2"/>
  <circle cy="168" r="3.5" fill="#10b981">
    <animate attributeName="cx" values="664;694" dur="1.4s" begin="0.9s" repeatCount="indefinite"/>
  </circle>

  <!-- Gold Daily -> Daily Rankings -->
  <line x1="812" y1="168" x2="836" y2="168" stroke="#30363d" stroke-width="2"/>
  <circle cy="168" r="3.5" fill="#10b981">
    <animate attributeName="cx" values="812;836" dur="1.4s" begin="1.1s" repeatCount="indefinite"/>
  </circle>

  <!-- Gold Daily -> Gold Weekly -> Weekly Rankings -->
  <path d="M 753 204 L 753 252" fill="none" stroke="#30363d" stroke-width="2"/>
  <circle cx="753" r="3.5" fill="#10b981">
    <animate attributeName="cy" values="204;252" dur="1.4s" begin="1.1s" repeatCount="indefinite"/>
  </circle>
  <line x1="812" y1="288" x2="836" y2="288" stroke="#30363d" stroke-width="2"/>
  <circle cy="288" r="3.5" fill="#10b981">
    <animate attributeName="cx" values="812;836" dur="1.4s" begin="1.3s" repeatCount="indefinite"/>
  </circle>

  <!-- Node 1: Bronze Ingest -->
  <rect x="20" y="132" width="130" height="72" rx="8" fill="#161b22" stroke="#f59e0b" stroke-opacity="0.75"/>
  <text x="30" y="152" fill="#f59e0b" font-family="ui-monospace, monospace" font-size="10" font-weight="700">BRONZE INGEST</text>
  <text x="30" y="169" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">hourly_forecast</text>
  <text x="30" y="191" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Full Fetch • Append</text>

  <!-- Node 2: Silver Validate -->
  <rect x="180" y="132" width="138" height="72" rx="8" fill="#161b22" stroke="#38bdf8" stroke-opacity="0.75"/>
  <text x="190" y="152" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="10" font-weight="700">SILVER VALIDATE</text>
  <text x="190" y="169" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">valid + rejects</text>
  <text x="190" y="191" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Stream • Append Split</text>

  <!-- Node 3: Silver Grid Map -->
  <rect x="166" y="252" width="166" height="72" rx="8" fill="#161b22" stroke="#38bdf8" stroke-opacity="0.75"/>
  <text x="176" y="272" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="10" font-weight="700">SILVER H3 GRID MAP</text>
  <text x="176" y="289" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">city_grid_map (res 5)</text>
  <text x="176" y="311" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">CDF Stream • MERGE</text>

  <!-- Node 4: Silver Enrich -->
  <rect x="366" y="132" width="140" height="72" rx="8" fill="#161b22" stroke="#38bdf8" stroke-opacity="0.75"/>
  <text x="376" y="152" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="10" font-weight="700">SILVER ENRICH</text>
  <text x="376" y="169" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">forecast_enriched</text>
  <text x="376" y="191" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Watermark Append</text>

  <!-- Node 5: Silver Latest View -->
  <rect x="536" y="132" width="128" height="72" rx="8" fill="#161b22" stroke="#38bdf8" stroke-dasharray="4 3"/>
  <text x="546" y="152" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="10" font-weight="700">SILVER LATEST</text>
  <text x="546" y="169" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">forecast_latest</text>
  <text x="546" y="191" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">VIEW (QUALIFY MAX)</text>

  <!-- Node 6: Gold Daily -->
  <rect x="694" y="132" width="118" height="72" rx="8" fill="#161b22" stroke="#10b981" stroke-opacity="0.75"/>
  <text x="704" y="152" fill="#10b981" font-family="ui-monospace, monospace" font-size="10" font-weight="700">GOLD DAILY</text>
  <text x="704" y="169" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">gold_city_daily</text>
  <text x="704" y="191" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Atomic Replace</text>

  <!-- Node 7: Gold Daily Ranking -->
  <rect x="836" y="132" width="104" height="72" rx="8" fill="#161b22" stroke="#10b981" stroke-opacity="0.75"/>
  <text x="844" y="152" fill="#10b981" font-family="ui-monospace, monospace" font-size="9.5" font-weight="700">DAILY RANK</text>
  <text x="844" y="169" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9">daily_ranking</text>
  <text x="844" y="191" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Atomic Replace</text>

  <!-- Node 8: Gold Weekly -->
  <rect x="694" y="252" width="118" height="72" rx="8" fill="#161b22" stroke="#10b981" stroke-opacity="0.75"/>
  <text x="704" y="272" fill="#10b981" font-family="ui-monospace, monospace" font-size="10" font-weight="700">GOLD WEEKLY</text>
  <text x="704" y="289" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9.5">gold_city_weekly</text>
  <text x="704" y="311" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Atomic Replace</text>

  <!-- Node 9: Gold Weekly Ranking -->
  <rect x="836" y="252" width="104" height="72" rx="8" fill="#161b22" stroke="#10b981" stroke-opacity="0.75"/>
  <text x="844" y="272" fill="#10b981" font-family="ui-monospace, monospace" font-size="9.5" font-weight="700">WEEKLY RANK</text>
  <text x="844" y="289" fill="#f0f6fc" font-family="ui-monospace, monospace" font-size="9">weekly_ranking</text>
  <text x="844" y="311" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9">Atomic Replace</text>

  <!-- Legend Footer -->
  <text x="20" y="346" fill="#8b949e" font-family="ui-monospace, monospace" font-size="10">Rejects sink: silver_hourly_forecast_rejects (append)  •  Checkpoints stored in /Volumes/&lt;catalog&gt;/open_meteo/landing/_checkpoints/</text>
</svg>

---

## Table Load Strategies

Every object in `<catalog>.open_meteo` uses a load strategy matched to how its upstream data arrives and how downstream consumers query it:

| Layer | Object | Source Script | Load Strategy | Grain / Key | Write & Failure Semantics |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Reference** | `dim_city` | `madellion/references/dim_cities.py` | **Incremental Auto Loader + Upsert (`MERGE`)** | `id` | Triggered on file arrival (`availableNow=True`). Reads only unprocessed Parquet files via checkpoint, geocodes cities asynchronously, and merges on `id`. Never deletes removed cities; skips unmatched names; failed batches do not advance the checkpoint. |
| **Reference** | `dim_weather_code` | `madellion/references/dim_weather_code.py` | **Idempotent Upsert (`MERGE`)** | `weather_code` | On-demand load from static WMO mapping (`ROWS`) with custom `severity_rank` (`0–5`). Inserts new codes and updates modified ones without rewriting unchanged rows or deleting removed codes. |
| **Bronze** | `bronze_hourly_forecast` | `madellion/bronze/ingest_forecast.py` | **Full Fetch + Append-Only (`APPEND`)** | `(latitude, longitude, forecast_time, fetched_at)` | Requests the full 7-day hourly window for every city in `dim_city` via batched async HTTP (`BATCH_SIZE=20`, `MAX_CONCURRENCY=10`). Stamps each run with `fetched_at` and appends immutable snapshots. |
| **Silver** | `silver_hourly_forecast` | `madellion/silver/validate_forecast.py` | **Incremental Stream + Append-Only (No Dedup)** | `(latitude, longitude, forecast_time, fetched_at)` | Structured Streaming (`readStream`, `availableNow=True`) with checkpoint reads only new Bronze Delta versions. Appends rows passing range and non-null checks, preserving full revision history. Warns if a location lacks 168 hours (`7d × 24h`). |
| **Silver** | `silver_hourly_forecast_rejects` | `madellion/silver/validate_forecast.py` | **Incremental Stream + Append-Only** | `(latitude, longitude, forecast_time, fetched_at)` | Quarantine sink populated in the same `foreachBatch` pass as `silver_hourly_forecast`; captures rows failing range or null checks instead of dropping them. |
| **Silver** | `silver_city_grid_map` | `madellion/silver/map_city_to_grid.py` | **Incremental CDF Stream + Upsert (`MERGE`)** | `city_id` | Streams `dim_city` Change Data Feed (`readChangeFeed=true`, `insert` & `update_postimage`, `availableNow=True`). Broadcast-joins cities to H3 res-5 1-ring (`K=1`, ~12.8 km) grid candidates, selects minimum `st_distancesphere` point, and merges on `city_id`. Raises `RuntimeError` after merging if any city has no candidate so the checkpoint does not advance. |
| **Silver** | `silver_city_forecast_enriched` | `madellion/silver/enrich_forecast.sql` | **Incremental Watermark Append (`INSERT INTO`)** | `(name, country, forecast_time, fetched_at)` | Processes only `silver_hourly_forecast` rows where `f.fetched_at > COALESCE(MAX(target.fetched_at), '1970-01-01')`. Broadcast-joins `silver_city_grid_map`, left-joins `dim_weather_code`, and computes hazard flags, local timestamps, lead hours, and per-fetch rolling windows (`3h`, `24h`, `1h` delta, daily min/max). |
| **Silver** | `silver_city_forecast_latest` | `madellion/silver/latest_enriched_forecast.sql` | **View (`CREATE OR REPLACE VIEW`)** | `(name, country, forecast_time)` | Zero-storage view recreated on each run. Uses `QUALIFY fetched_at = MAX(fetched_at) OVER (PARTITION BY name, country)` so each city exposes its newest fetch (cities absent from the latest run retain their prior fetch). |
| **Gold** | `gold_city_daily` | `madellion/gold/city_daily_metrics.sql` | **Atomic Full Refresh (`CREATE OR REPLACE TABLE`)** | `(name, country, forecast_date)` | Rebuilds local-date city summaries from `silver_city_forecast_latest`. Behaves like truncate + load with atomic swap (no empty-table reads) and Delta time travel. Flags `is_complete` (`hours_covered >= 23` for DST days). |
| **Gold** | `gold_city_weekly` | `madellion/gold/city_weekly_metrics.sql` | **Atomic Full Refresh (`CREATE OR REPLACE TABLE`)** | `(name, country)` | Rebuilds 7-day outlook (`period_key = 'forecast_week'`) from complete days in `gold_city_daily`, computing temperature slope (`regr_slope`), variability (`stddev`), wettest day, and hazard counts. |
| **Gold** | `gold_city_daily_ranking` | `madellion/gold/city_rankings.sql` | **Atomic Full Refresh (`CREATE OR REPLACE TABLE`)** | `(name, country, period_key)` | Rebuilds per-date cross-city z-scores (`z_temperature`, `z_rain`, `z_comfort`) and weighted `travel_score` across complete days in `gold_city_daily`. |
| **Gold** | `gold_city_weekly_ranking` | `madellion/gold/city_rankings.sql` | **Atomic Full Refresh (`CREATE OR REPLACE TABLE`)** | `(name, country, period_key)` | Runs the same parameterized ranking SQL against `gold_city_weekly` to score and rank cities across the forecast week. |

---

## Write Mechanics in Action

<svg viewBox="0 0 960 220" width="100%" xmlns="http://www.w3.org/2000/svg">
  <rect x="0" y="0" width="960" height="220" rx="12" fill="#0d1117" stroke="#30363d" stroke-width="1.5"/>
  <text x="20" y="28" fill="#f0f6fc" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="13" font-weight="700">FIVE DELTA WRITE PATTERNS USED IN THIS PIPELINE</text>

  <!-- Pattern 1: Append-Only -->
  <rect x="20" y="46" width="174" height="156" rx="8" fill="#161b22" stroke="#30363d"/>
  <text x="32" y="68" fill="#f59e0b" font-family="ui-monospace, monospace" font-size="10" font-weight="700">1. APPEND SNAPSHOT</text>
  <rect x="32" y="84" width="42" height="32" rx="4" fill="#21262d" stroke="#f59e0b" stroke-opacity="0.5"/>
  <text x="53" y="104" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">t0</text>
  <rect x="80" y="84" width="42" height="32" rx="4" fill="#21262d" stroke="#f59e0b" stroke-opacity="0.5"/>
  <text x="101" y="104" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">t1</text>
  <g>
    <rect x="128" y="84" width="48" height="32" rx="4" fill="#f59e0b" fill-opacity="0.2" stroke="#f59e0b"/>
    <text x="152" y="104" fill="#f59e0b" font-family="ui-monospace, monospace" font-size="9" font-weight="700" text-anchor="middle">+t2</text>
    <animateTransform attributeName="transform" type="translate" values="18,0; 0,0; 0,0" dur="2.4s" repeatCount="indefinite"/>
    <animate attributeName="opacity" values="0;1;1" dur="2.4s" repeatCount="indefinite"/>
  </g>
  <text x="32" y="140" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">Immutable history per</text>
  <text x="32" y="154" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">fetched_at timestamp.</text>
  <text x="32" y="186" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9">bronze_hourly_forecast</text>

  <!-- Pattern 2: Stream Split -->
  <rect x="206" y="46" width="174" height="156" rx="8" fill="#161b22" stroke="#30363d"/>
  <text x="218" y="68" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="10" font-weight="700">2. STREAM SPLIT</text>
  <rect x="218" y="88" width="54" height="24" rx="4" fill="#21262d" stroke="#38bdf8"/>
  <text x="245" y="104" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">delta</text>
  <line x1="272" y1="95" x2="306" y2="85" stroke="#10b981" stroke-width="1.5"/>
  <line x1="272" y1="105" x2="306" y2="115" stroke="#f85149" stroke-width="1.5"/>
  <circle r="3" fill="#10b981">
    <animateMotion dur="1.6s" repeatCount="indefinite" path="M 272 95 L 306 85"/>
  </circle>
  <circle r="3" fill="#f85149">
    <animateMotion dur="2.2s" repeatCount="indefinite" path="M 272 105 L 306 115"/>
  </circle>
  <rect x="306" y="74" width="62" height="20" rx="4" fill="#10b981" fill-opacity="0.18" stroke="#10b981"/>
  <text x="337" y="88" fill="#10b981" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">valid</text>
  <rect x="306" y="104" width="62" height="20" rx="4" fill="#f85149" fill-opacity="0.18" stroke="#f85149"/>
  <text x="337" y="118" fill="#f85149" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">rejects</text>
  <text x="218" y="140" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">Checkpointed stream,</text>
  <text x="218" y="154" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">append without dedup.</text>
  <text x="218" y="186" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9">silver_hourly_forecast*</text>

  <!-- Pattern 3: Incremental MERGE -->
  <rect x="392" y="46" width="174" height="156" rx="8" fill="#161b22" stroke="#30363d"/>
  <text x="404" y="68" fill="#a78bfa" font-family="ui-monospace, monospace" font-size="10" font-weight="700">3. STREAM / CDF MERGE</text>
  <rect x="404" y="84" width="72" height="32" rx="4" fill="#21262d" stroke="#a78bfa" stroke-opacity="0.6"/>
  <text x="440" y="104" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">UPDATE</text>
  <rect x="482" y="84" width="72" height="32" rx="4" fill="#a78bfa" fill-opacity="0.2" stroke="#a78bfa">
    <animate attributeName="fill-opacity" values="0.1;0.38;0.1" dur="2s" repeatCount="indefinite"/>
  </rect>
  <text x="518" y="104" fill="#d2a8ff" font-family="ui-monospace, monospace" font-size="9" font-weight="700" text-anchor="middle">INSERT</text>
  <text x="404" y="140" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">Auto Loader / CDF delta</text>
  <text x="404" y="154" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">upserted by key.</text>
  <text x="404" y="186" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9">dim_* • city_grid_map</text>

  <!-- Pattern 4: Watermark + View -->
  <rect x="578" y="46" width="174" height="156" rx="8" fill="#161b22" stroke="#30363d"/>
  <text x="590" y="68" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="10" font-weight="700">4. WATERMARK + VIEW</text>
  <rect x="590" y="84" width="64" height="32" rx="4" fill="#21262d" stroke="#30363d"/>
  <text x="622" y="104" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">&lt;= MAX</text>
  <line x1="660" y1="78" x2="660" y2="122" stroke="#38bdf8" stroke-width="2" stroke-dasharray="3 2"/>
  <rect x="668" y="84" width="72" height="32" rx="4" fill="#38bdf8" fill-opacity="0.2" stroke="#38bdf8">
    <animate attributeName="opacity" values="0.35;1;0.35" dur="2s" repeatCount="indefinite"/>
  </rect>
  <text x="704" y="104" fill="#38bdf8" font-family="ui-monospace, monospace" font-size="9" font-weight="700" text-anchor="middle">&gt; MAX</text>
  <text x="590" y="140" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">Appends newer fetches;</text>
  <text x="590" y="154" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">view picks latest/city.</text>
  <text x="590" y="186" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9">enriched -&gt; latest view</text>

  <!-- Pattern 5: Atomic Replace -->
  <rect x="764" y="46" width="176" height="156" rx="8" fill="#161b22" stroke="#30363d"/>
  <text x="776" y="68" fill="#10b981" font-family="ui-monospace, monospace" font-size="10" font-weight="700">5. ATOMIC REPLACE</text>
  <rect x="776" y="84" width="70" height="32" rx="4" fill="#21262d" stroke="#30363d">
    <animate attributeName="opacity" values="1;0.3;1" dur="2.6s" repeatCount="indefinite"/>
  </rect>
  <text x="811" y="104" fill="#8b949e" font-family="ui-monospace, monospace" font-size="9" text-anchor="middle">v1</text>
  <rect x="858" y="84" width="70" height="32" rx="4" fill="#10b981" fill-opacity="0.2" stroke="#10b981">
    <animate attributeName="opacity" values="0.3;1;0.3" dur="2.6s" repeatCount="indefinite"/>
  </rect>
  <text x="893" y="104" fill="#10b981" font-family="ui-monospace, monospace" font-size="9" font-weight="700" text-anchor="middle">v2</text>
  <text x="776" y="140" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">CREATE OR REPLACE;</text>
  <text x="776" y="154" fill="#8b949e" font-family="ui-sans-serif, system-ui, sans-serif" font-size="10">zero empty reads.</text>
  <text x="776" y="186" fill="#c9d1d9" font-family="ui-monospace, monospace" font-size="9">gold_city_*</text>
</svg>

---

## Jobs & Orchestration (`resources/open_meteo_jobs.yml`)

| Job | Trigger | Purpose |
| :--- | :--- | :--- |
| `open_meteo_dim_weather_code` | Manual | Seeds or updates `dim_weather_code` from static WMO definitions. |
| `open_meteo_dim_city` | File arrival on `/Volumes/<catalog>/open_meteo/landing/cities/` (65s debounce) | Runs Auto Loader + async geocoding to merge new cities into `dim_city`. |
| `meteo_forecast_on_city_update` | Table update on `<catalog>.open_meteo.dim_city` (65s debounce) | Triggers `meteo_weather_forecast_etl` immediately after `dim_city` changes. |
| `meteo_weather_forecast_etl` | Daily cron (`0 0 0 * * ?` UTC) + triggered by `meteo_forecast_on_city_update` | Runs the 9-task Bronze → Silver → Gold DAG using Serverless Python + SQL Warehouse tasks. |

---

## Project Layout

```text
├── databricks.yml                      # DABs config (dev/prod catalogs, wheel build, warehouse lookup)
├── resources/
│   └── open_meteo_jobs.yml             # 4 Databricks job definitions & triggers
├── open_meteo/                         # Packaged Python wheel
│   ├── client.py                       # Async httpx client (semaphore=10, batch=20, 429/5xx backoff)
│   ├── schemas.py                      # Pydantic response & Literal unit validation
│   ├── exceptions.py                   # OpenMeteoError, GeocodingError, ForecastError
│   └── utils.py                        # run_sync (event-loop safe) & structured logging
└── madellion/
    ├── references/
    │   ├── dim_cities.py               # Auto Loader + MERGE -> dim_city
    │   └── dim_weather_code.py         # Static MERGE -> dim_weather_code
    ├── bronze/
    │   └── ingest_forecast.py          # Full-fetch append -> bronze_hourly_forecast
    ├── silver/
    │   ├── validate_forecast.py        # Stream append split -> silver_hourly_forecast & rejects
    │   ├── map_city_to_grid.py         # CDF stream + H3 res-5 broadcast MERGE -> silver_city_grid_map
    │   ├── enrich_forecast.sql         # Watermark append + rolling windows -> silver_city_forecast_enriched
    │   └── latest_enriched_forecast.sql# View (QUALIFY MAX fetched_at) -> silver_city_forecast_latest
    └── gold/
        ├── city_daily_metrics.sql      # Atomic replace -> gold_city_daily
        ├── city_weekly_metrics.sql     # Atomic replace -> gold_city_weekly
        └── city_rankings.sql           # Shared atomic replace -> gold_city_daily_ranking & weekly_ranking
```

---

## Deployment

```bash
# Validate Databricks Asset Bundle
databricks bundle validate -t dev

# Build wheel and deploy jobs to dev or prod
databricks bundle deploy -t dev
databricks bundle deploy -t prod

# Seed reference lookup and run the main ETL job
databricks bundle run open_meteo_dim_weather_code -t dev
databricks bundle run meteo_weather_forecast_etl -t dev
```
