-- Snowflake procedural pipeline to populate ODS and star schemas
USE DATABASE WEATHER_ANALYTICS_DB;

-- =====================================================================
-- Copy staged JSON into RAW_LANDING.WEATHER_RAW
-- =====================================================================
CREATE OR REPLACE PROCEDURE RAW_LANDING.SP_LOAD_WEATHER_STAGE()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    copy_result RESULTSET;
    rows_loaded NUMBER := 0;
BEGIN
    copy_result := (
        COPY INTO RAW_LANDING.WEATHER_RAW (RAW_VARIANT, SOURCE_FILE_NAME)
        FROM (
            SELECT $1, METADATA$FILENAME
            FROM @RAW_LANDING.WEATHER_STAGE
        )
        FILE_FORMAT = (FORMAT_NAME => RAW_LANDING.JSON_FF)
        ON_ERROR = 'CONTINUE'
    );

    SELECT NVL(SUM(ROWS_LOADED), 0)
    INTO :rows_loaded
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    RETURN 'Loaded ' || rows_loaded || ' raw rows from stage';
END;
$$;

-- =====================================================================
-- Parse VARIANT payloads into the 3NF layer using FLATTEN + MERGE
-- =====================================================================
CREATE OR REPLACE PROCEDURE ODS_3NF.SP_PROCESS_WEATHER_RAW(BATCH_LIMIT NUMBER DEFAULT 1000)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_limit NUMBER := NVL(BATCH_LIMIT, 1000);
    v_rows NUMBER;
BEGIN
    CREATE OR REPLACE TEMP TABLE TMP_NEW_RAW AS
    SELECT RAW_ID,
           RAW_VARIANT,
           SOURCE_FILE_NAME,
           INGESTED_AT,
           RAW_VARIANT:latitude::FLOAT AS LATITUDE,
           RAW_VARIANT:longitude::FLOAT AS LONGITUDE,
           RAW_VARIANT:timezone::STRING AS TIMEZONE
    FROM RAW_LANDING.WEATHER_RAW
    WHERE PROCESSED_AT IS NULL
    ORDER BY INGESTED_AT
    LIMIT v_limit;

    SELECT COUNT(*) INTO :v_rows FROM TMP_NEW_RAW;
    IF (v_rows = 0) THEN
        RETURN 'No raw rows pending processing';
    END IF;

    MERGE INTO ODS_3NF.LOCATION tgt
    USING (
        SELECT DISTINCT LATITUDE, LONGITUDE, TIMEZONE
        FROM TMP_NEW_RAW
    ) src
    ON tgt.LATITUDE = src.LATITUDE
       AND tgt.LONGITUDE = src.LONGITUDE
       AND tgt.TIMEZONE = src.TIMEZONE
    WHEN NOT MATCHED THEN INSERT (LATITUDE, LONGITUDE, TIMEZONE, CITY_NAME, STATE_NAME)
    VALUES (src.LATITUDE, src.LONGITUDE, src.TIMEZONE, NULL, NULL);

    CREATE OR REPLACE TEMP TABLE TMP_RAW_ENRICHED AS
    SELECT n.RAW_ID,
           n.RAW_VARIANT,
           n.SOURCE_FILE_NAME,
           n.INGESTED_AT,
           n.TIMEZONE,
           loc.LOCATION_ID
    FROM TMP_NEW_RAW n
    JOIN ODS_3NF.LOCATION loc
      ON loc.LATITUDE = n.LATITUDE
     AND loc.LONGITUDE = n.LONGITUDE
     AND loc.TIMEZONE = n.TIMEZONE;

    MERGE INTO ODS_3NF.INGESTION_BATCH tgt
    USING (
        SELECT DISTINCT LOCATION_ID,
               'open-meteo' AS SOURCE_SYSTEM,
               SOURCE_FILE_NAME,
               INGESTED_AT::TIMESTAMP_NTZ AS FETCHED_AT_UTC
        FROM TMP_RAW_ENRICHED
    ) src
    ON tgt.LOCATION_ID = src.LOCATION_ID
       AND tgt.RAW_FILE_NAME = src.SOURCE_FILE_NAME
       AND tgt.FETCHED_AT_UTC = src.FETCHED_AT_UTC
    WHEN NOT MATCHED THEN INSERT (LOCATION_ID, SOURCE_SYSTEM, RAW_FILE_NAME, FETCHED_AT_UTC)
    VALUES (src.LOCATION_ID, src.SOURCE_SYSTEM, src.SOURCE_FILE_NAME, src.FETCHED_AT_UTC);

    CREATE OR REPLACE TEMP TABLE TMP_RAW_BATCH AS
    SELECT e.RAW_ID,
           e.RAW_VARIANT,
           e.SOURCE_FILE_NAME,
           e.INGESTED_AT,
           e.TIMEZONE,
           e.LOCATION_ID,
           ib.INGESTION_BATCH_ID
    FROM TMP_RAW_ENRICHED e
    JOIN ODS_3NF.INGESTION_BATCH ib
      ON ib.LOCATION_ID = e.LOCATION_ID
     AND ib.RAW_FILE_NAME = e.SOURCE_FILE_NAME
     AND ib.FETCHED_AT_UTC = e.INGESTED_AT::TIMESTAMP_NTZ;

    CREATE OR REPLACE TEMP TABLE TMP_HOURLY AS
    SELECT b.RAW_ID,
           b.LOCATION_ID,
           b.INGESTION_BATCH_ID,
           CONVERT_TIMEZONE(
               b.TIMEZONE,
               'UTC',
               TO_TIMESTAMP_NTZ(REPLACE(time_kv.VALUE::STRING, 'T', ' '))
           ) AS OBSERVATION_TIME_UTC,
           b.RAW_VARIANT:hourly.temperature_2m[time_kv.INDEX]::FLOAT AS TEMPERATURE_C,
           b.RAW_VARIANT:hourly.relative_humidity_2m[time_kv.INDEX]::NUMBER(3,0) AS RELATIVE_HUMIDITY_PCT,
           b.RAW_VARIANT:hourly.precipitation[time_kv.INDEX]::FLOAT AS PRECIPITATION_MM,
           (b.RAW_VARIANT:hourly.windspeed_10m[time_kv.INDEX]::FLOAT * 1000 / 3600) AS WINDSPEED_MS
    FROM TMP_RAW_BATCH b,
         LATERAL FLATTEN(INPUT => b.RAW_VARIANT:hourly.time) time_kv;

    CREATE OR REPLACE TEMP TABLE TMP_HOURLY_INVALID AS
    SELECT *
    FROM TMP_HOURLY
    WHERE (PRECIPITATION_MM IS NOT NULL AND PRECIPITATION_MM < 0)
       OR (WINDSPEED_MS IS NOT NULL AND WINDSPEED_MS < 0)
       OR (RELATIVE_HUMIDITY_PCT IS NOT NULL AND (RELATIVE_HUMIDITY_PCT < 0 OR RELATIVE_HUMIDITY_PCT > 100));

    INSERT INTO ODS_3NF.MEASUREMENT_QUALITY_ISSUES (
        RAW_ID,
        LOCATION_ID,
        INGESTION_BATCH_ID,
        OBSERVATION_TIME_UTC,
        TEMPERATURE_C,
        RELATIVE_HUMIDITY_PCT,
        PRECIPITATION_MM,
        WINDSPEED_MS,
        ISSUE_REASON
    )
    SELECT RAW_ID,
           LOCATION_ID,
           INGESTION_BATCH_ID,
           OBSERVATION_TIME_UTC,
           TEMPERATURE_C,
           RELATIVE_HUMIDITY_PCT,
           PRECIPITATION_MM,
           WINDSPEED_MS,
           CASE
               WHEN PRECIPITATION_MM IS NOT NULL AND PRECIPITATION_MM < 0 THEN 'negative_precipitation'
               WHEN WINDSPEED_MS IS NOT NULL AND WINDSPEED_MS < 0 THEN 'negative_windspeed'
               WHEN RELATIVE_HUMIDITY_PCT IS NOT NULL AND (RELATIVE_HUMIDITY_PCT < 0 OR RELATIVE_HUMIDITY_PCT > 100) THEN 'humidity_out_of_range'
               ELSE 'unknown'
           END AS ISSUE_REASON
    FROM TMP_HOURLY_INVALID;

    CREATE OR REPLACE TEMP TABLE TMP_HOURLY_VALID AS
    SELECT *
    FROM TMP_HOURLY
    MINUS
    SELECT * FROM TMP_HOURLY_INVALID;

    MERGE INTO ODS_3NF.HOURLY_MEASUREMENT tgt
    USING (
        SELECT LOCATION_ID,
               INGESTION_BATCH_ID,
               OBSERVATION_TIME_UTC,
               TEMPERATURE_C,
               RELATIVE_HUMIDITY_PCT,
               PRECIPITATION_MM,
               WINDSPEED_MS
        FROM TMP_HOURLY_VALID
    ) src
    ON tgt.LOCATION_ID = src.LOCATION_ID
       AND tgt.OBSERVATION_TIME_UTC = src.OBSERVATION_TIME_UTC
    WHEN MATCHED THEN UPDATE SET
        tgt.INGESTION_BATCH_ID = src.INGESTION_BATCH_ID,
        tgt.TEMPERATURE_C = src.TEMPERATURE_C,
        tgt.RELATIVE_HUMIDITY_PCT = src.RELATIVE_HUMIDITY_PCT,
        tgt.PRECIPITATION_MM = src.PRECIPITATION_MM,
        tgt.WINDSPEED_MS = src.WINDSPEED_MS,
        tgt.RECORD_UPDATED_AT_UTC = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
    WHEN NOT MATCHED THEN INSERT (
        LOCATION_ID,
        INGESTION_BATCH_ID,
        OBSERVATION_TIME_UTC,
        TEMPERATURE_C,
        RELATIVE_HUMIDITY_PCT,
        PRECIPITATION_MM,
        WINDSPEED_MS
    ) VALUES (
        src.LOCATION_ID,
        src.INGESTION_BATCH_ID,
        src.OBSERVATION_TIME_UTC,
        src.TEMPERATURE_C,
        src.RELATIVE_HUMIDITY_PCT,
        src.PRECIPITATION_MM,
        src.WINDSPEED_MS
    );

    UPDATE RAW_LANDING.WEATHER_RAW
    SET PROCESSED_AT = CURRENT_TIMESTAMP()
    WHERE RAW_ID IN (SELECT RAW_ID FROM TMP_NEW_RAW);

    RETURN 'Processed ' || v_rows || ' raw files into ODS';
END;
$$;

-- =====================================================================
-- Refresh star schema dimensions and fact table
-- =====================================================================
CREATE OR REPLACE PROCEDURE STAR_DM.SP_REFRESH_WEATHER_STAR()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_dim_loc_inserts NUMBER;
    v_dim_loc_updates NUMBER;
    v_fact_upserts NUMBER;
BEGIN
    CREATE OR REPLACE TEMP TABLE TMP_LOC_SNAPSHOT AS
    SELECT LOCATION_ID,
           LATITUDE,
           LONGITUDE,
           TIMEZONE,
           CITY_NAME,
           STATE_NAME
    FROM ODS_3NF.LOCATION;

        CREATE OR REPLACE TEMP TABLE TMP_LOC_COMPARE AS
        SELECT s.*,
                     dl.LOCATION_SK,
                     CASE WHEN dl.LOCATION_SK IS NULL THEN TRUE ELSE FALSE END AS IS_NEW,
                     CASE WHEN dl.LOCATION_SK IS NOT NULL AND (
                                        NVL(s.LATITUDE, -9999) <> NVL(dl.LATITUDE, -9999)
                                 OR NVL(s.LONGITUDE, -9999) <> NVL(dl.LONGITUDE, -9999)
                                 OR NVL(s.TIMEZONE, 'NA') <> NVL(dl.TIMEZONE, 'NA')
                                 OR NVL(s.CITY_NAME, 'NA') <> NVL(dl.CITY_NAME, 'NA')
                                 OR NVL(s.STATE_NAME, 'NA') <> NVL(dl.STATE_NAME, 'NA')
                             ) THEN TRUE ELSE FALSE END AS IS_CHANGED
        FROM TMP_LOC_SNAPSHOT s
        LEFT JOIN STAR_DM.DIM_LOCATION dl
            ON dl.LOCATION_ID = s.LOCATION_ID
         AND dl.IS_CURRENT = TRUE;

        UPDATE STAR_DM.DIM_LOCATION dl
        SET IS_CURRENT = FALSE,
                EFFECTIVE_END_UTC = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
        FROM TMP_LOC_COMPARE cmp
        WHERE dl.LOCATION_SK = cmp.LOCATION_SK
            AND cmp.IS_CHANGED;

        INSERT INTO STAR_DM.DIM_LOCATION (
        LOCATION_ID,
        LATITUDE,
        LONGITUDE,
        TIMEZONE,
        CITY_NAME,
        STATE_NAME,
        EFFECTIVE_START_UTC,
        EFFECTIVE_END_UTC,
        IS_CURRENT
    )
        SELECT LOCATION_ID,
                     LATITUDE,
                     LONGITUDE,
                     TIMEZONE,
                     CITY_NAME,
                     STATE_NAME,
                     CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
                     NULL,
                     TRUE
        FROM TMP_LOC_COMPARE
        WHERE IS_NEW OR IS_CHANGED;

        SELECT COUNT(*) INTO :v_dim_loc_updates FROM TMP_LOC_COMPARE WHERE IS_CHANGED;
        SELECT COUNT(*) INTO :v_dim_loc_inserts FROM TMP_LOC_COMPARE WHERE IS_NEW OR IS_CHANGED;

    MERGE INTO STAR_DM.DIM_INGESTION_BATCH tgt
    USING (
        SELECT INGESTION_BATCH_ID,
               LOCATION_ID,
               SOURCE_SYSTEM,
               RAW_FILE_NAME,
               FETCHED_AT_UTC
        FROM ODS_3NF.INGESTION_BATCH
    ) src
    ON tgt.INGESTION_BATCH_ID = src.INGESTION_BATCH_ID
    WHEN MATCHED THEN UPDATE SET
        tgt.LOCATION_ID = src.LOCATION_ID,
        tgt.SOURCE_SYSTEM = src.SOURCE_SYSTEM,
        tgt.RAW_FILE_NAME = src.RAW_FILE_NAME,
        tgt.FETCHED_AT_UTC = src.FETCHED_AT_UTC
    WHEN NOT MATCHED THEN INSERT (
        INGESTION_BATCH_ID,
        LOCATION_ID,
        SOURCE_SYSTEM,
        RAW_FILE_NAME,
        FETCHED_AT_UTC
    ) VALUES (
        src.INGESTION_BATCH_ID,
        src.LOCATION_ID,
        src.SOURCE_SYSTEM,
        src.RAW_FILE_NAME,
        src.FETCHED_AT_UTC
    );

    MERGE INTO STAR_DM.DIM_TIME_HOURLY tgt
    USING (
        SELECT DISTINCT OBSERVATION_TIME_UTC,
               DATE(OBSERVATION_TIME_UTC) AS OBS_DATE,
               DATE_PART('HOUR', OBSERVATION_TIME_UTC) AS OBS_HOUR,
               DATE_PART('WEEK', OBSERVATION_TIME_UTC) AS OBS_WEEK,
               DATE_PART('MONTH', OBSERVATION_TIME_UTC) AS OBS_MONTH,
               DATE_PART('YEAR', OBSERVATION_TIME_UTC) AS OBS_YEAR
        FROM ODS_3NF.HOURLY_MEASUREMENT
    ) src
    ON tgt.OBSERVATION_TIME_UTC = src.OBSERVATION_TIME_UTC
    WHEN MATCHED THEN UPDATE SET
        tgt.OBSERVATION_DATE = src.OBS_DATE,
        tgt.OBSERVATION_HOUR = src.OBS_HOUR,
        tgt.OBSERVATION_WEEK = src.OBS_WEEK,
        tgt.OBSERVATION_MONTH = src.OBS_MONTH,
        tgt.OBSERVATION_YEAR = src.OBS_YEAR
    WHEN NOT MATCHED THEN INSERT (
        OBSERVATION_TIME_UTC,
        OBSERVATION_DATE,
        OBSERVATION_HOUR,
        OBSERVATION_WEEK,
        OBSERVATION_MONTH,
        OBSERVATION_YEAR
    ) VALUES (
        src.OBSERVATION_TIME_UTC,
        src.OBS_DATE,
        src.OBS_HOUR,
        src.OBS_WEEK,
        src.OBS_MONTH,
        src.OBS_YEAR
    );

    CREATE OR REPLACE TEMP TABLE TMP_FACT_SOURCE AS
    SELECT hm.LOCATION_ID,
           hm.INGESTION_BATCH_ID,
           hm.OBSERVATION_TIME_UTC,
           hm.TEMPERATURE_C,
           hm.RELATIVE_HUMIDITY_PCT,
           hm.PRECIPITATION_MM,
           hm.WINDSPEED_MS,
           hm.RECORD_UPDATED_AT_UTC,
           dl.LOCATION_SK,
           dib.INGESTION_BATCH_SK,
           dt.TIME_SK
    FROM ODS_3NF.HOURLY_MEASUREMENT hm
    JOIN STAR_DM.DIM_LOCATION dl
      ON dl.LOCATION_ID = hm.LOCATION_ID
     AND dl.IS_CURRENT = TRUE
    JOIN STAR_DM.DIM_INGESTION_BATCH dib
      ON dib.INGESTION_BATCH_ID = hm.INGESTION_BATCH_ID
    JOIN STAR_DM.DIM_TIME_HOURLY dt
      ON dt.OBSERVATION_TIME_UTC = hm.OBSERVATION_TIME_UTC;

    MERGE INTO STAR_DM.FACT_WEATHER_HOURLY tgt
    USING TMP_FACT_SOURCE src
    ON tgt.LOCATION_SK = src.LOCATION_SK
       AND tgt.TIME_SK = src.TIME_SK
    WHEN MATCHED THEN UPDATE SET
        tgt.INGESTION_BATCH_SK = src.INGESTION_BATCH_SK,
        tgt.TEMPERATURE_C = src.TEMPERATURE_C,
        tgt.RELATIVE_HUMIDITY_PCT = src.RELATIVE_HUMIDITY_PCT,
        tgt.PRECIPITATION_MM = src.PRECIPITATION_MM,
        tgt.WINDSPEED_MS = src.WINDSPEED_MS,
        tgt.RECORD_UPDATED_AT_UTC = src.RECORD_UPDATED_AT_UTC
    WHEN NOT MATCHED THEN INSERT (
        LOCATION_SK,
        TIME_SK,
        INGESTION_BATCH_SK,
        TEMPERATURE_C,
        RELATIVE_HUMIDITY_PCT,
        PRECIPITATION_MM,
        WINDSPEED_MS,
        RECORD_UPDATED_AT_UTC
    ) VALUES (
        src.LOCATION_SK,
        src.TIME_SK,
        src.INGESTION_BATCH_SK,
        src.TEMPERATURE_C,
        src.RELATIVE_HUMIDITY_PCT,
        src.PRECIPITATION_MM,
        src.WINDSPEED_MS,
        src.RECORD_UPDATED_AT_UTC
    );

    SELECT COUNT(*) INTO :v_fact_upserts
    FROM STAR_DM.FACT_WEATHER_HOURLY
    WHERE RECORD_UPDATED_AT_UTC = (
        SELECT MAX(RECORD_UPDATED_AT_UTC) FROM ODS_3NF.HOURLY_MEASUREMENT
    );

    RETURN 'Star refresh complete; dim_location inserts=' || v_dim_loc_inserts ||
           ', dim_location updates=' || v_dim_loc_updates ||
           ', fact upserts=' || v_fact_upserts;
END;
$$;
