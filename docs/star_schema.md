# Weather Analytics Star Schema

```mermaid
erDiagram
    DIM_LOCATION {
        number location_sk PK
        number location_id
        number latitude
        number longitude
        string timezone
        string city_name
        string state_name
        datetime effective_start_utc
        datetime effective_end_utc
        boolean is_current
    }
    DIM_TIME_HOURLY {
        number time_sk PK
        datetime observation_time_utc
        date observation_date
        number observation_hour
        number observation_week
        number observation_month
        number observation_year
    }
    DIM_INGESTION_BATCH {
        number ingestion_batch_sk PK
        number ingestion_batch_id
        datetime fetched_at_utc
        string source_system
        string raw_file_name
    }
    FACT_WEATHER_HOURLY {
        number fact_weather_hourly_sk PK
        number location_sk FK
        number time_sk FK
        number ingestion_batch_sk FK
        number temperature_c
        number relative_humidity_pct
        number precipitation_mm
        number windspeed_ms
        datetime record_updated_at_utc
    }

    DIM_LOCATION ||--o{ FACT_WEATHER_HOURLY : describes
    DIM_TIME_HOURLY ||--o{ FACT_WEATHER_HOURLY : occurs_at
    DIM_INGESTION_BATCH ||--o{ FACT_WEATHER_HOURLY : sourced_from
```

## Design Notes
- Business keys (`location_id`, `observation_time_utc`, `ingestion_batch_id`) persist in the dimensions to keep lineage back to the 3NF layer.
- Slowly changing dimension type 2 is modeled on `dim_location` via the effective window columns, while `dim_ ingestion_batch` and `dim_time_hourly` remain type 1.
- `fact_weather_hourly` keeps only numeric measures and surrogate foreign keys to support performant OLAP-style queries in Snowflake.
