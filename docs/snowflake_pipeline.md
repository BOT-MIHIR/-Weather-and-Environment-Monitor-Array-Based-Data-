# Snowflake Weather Pipeline Guide

## Prerequisites
- Execute `snowflake/create_star_schema.sql` in order. This boots the database, schemas, raw landing table (with metadata columns), 3NF layer, surrogate key sequences, and the dimensional tables.
- Grant the integration role `USAGE` and `OPERATE` permissions on the database, schemas, stage, and procedures to the automation role that will orchestrate the pipeline.
- Load raw Open-Meteo JSON files into the managed stage `RAW_LANDING.WEATHER_STAGE` (e.g., `PUT file://weather_2025-01-01_00-00-00.json @RAW_LANDING.WEATHER_STAGE`).

## End-to-End Flow
1. **Land raw payloads**
   - Call `CALL RAW_LANDING.SP_LOAD_WEATHER_STAGE();`
   - The procedure issues a `COPY INTO` command to persist each JSON document as a VARIANT row in `RAW_LANDING.WEATHER_RAW`, tracking file lineage and ingestion timestamps.

2. **Normalize to 3NF**
   - Run `CALL ODS_3NF.SP_PROCESS_WEATHER_RAW(<batch_limit optional>);`
   - The procedure:
     - Pulls unprocessed raw rows (bounded by `batch_limit`).
     - Uses `MERGE` statements to upsert into `ODS_3NF.LOCATION` and `ODS_3NF.INGESTION_BATCH`.
     - Applies `LATERAL FLATTEN` over the hour-level arrays, aligns metrics by array index, and converts local times to UTC.
     - Upserts the hourly facts via `ON MATCH UPDATE` logic while stamping lineage and update timestamps.
     - Marks the source raw rows with `processed_at` to prevent reprocessing.

3. **Build the star schema**
   - Execute `CALL STAR_DM.SP_REFRESH_WEATHER_STAR();`
   - The refresh routine:
     - Maintains `DIM_LOCATION` as a Type 2 SCD by expiring changed current rows and inserting refreshed versions with new surrogate keys.
     - Keeps `DIM_INGESTION_BATCH` and `DIM_TIME_HOURLY` in sync through deterministic `MERGE` operations.
     - Joins the dimension surrogate keys back to `ODS_3NF.HOURLY_MEASUREMENT` and upserts `FACT_WEATHER_HOURLY`.

## Operational Recommendations
- Schedule the procedures in a Snowflake `TASK` chain: load stage → process raw → refresh star. Each task can check the return message for auditing.
- Monitor `RAW_LANDING.WEATHER_RAW` for rows where `processed_at` remains null to catch ingestion failures.
- To reprocess a file, set `processed_at` to null for the target `raw_id` and rerun the ODS procedure; the `MERGE` operations will deduplicate naturally.
- Downstream analytics should filter `DIM_LOCATION` on `is_current = TRUE` unless historical context by effective date is required.
