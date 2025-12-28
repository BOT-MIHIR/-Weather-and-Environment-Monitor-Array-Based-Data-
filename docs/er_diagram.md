# Weather Data ER Diagram

```mermaid
erDiagram
    LOCATION {
        integer location_id PK
        numeric latitude
        numeric longitude
        text timezone
    }
    INGESTION_BATCH {
        integer ingestion_batch_id PK
        integer location_id FK
        text source_system
        text raw_file_name
        datetime fetched_at_utc
        datetime created_at_utc
    }
    HOURLY_MEASUREMENT {
        integer hourly_measurement_id PK
        integer location_id FK
        integer ingestion_batch_id FK
        datetime observation_time_utc
        numeric temperature_c
        integer relative_humidity_pct
        numeric precipitation_mm
        numeric windspeed_ms
    }

    LOCATION ||--o{ INGESTION_BATCH : records
    LOCATION ||--o{ HOURLY_MEASUREMENT : observes
    INGESTION_BATCH ||--o{ HOURLY_MEASUREMENT : produces
```

The schema separates static location attributes, ingestion metadata, and atomic hourly observations to maintain third normal form. Each ingestion batch is tied to one location and can generate many hourly measurements. Unique constraints in the DDL enforce deduplication rules so that each location and observation timestamp pair is stored only once while keeping lineage to the most recent ingestion batch.
