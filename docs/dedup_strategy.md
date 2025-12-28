# Deduplication Strategy

1. **Schema constraints**
   - The hourly_measurement table enforces a unique key on `(location_id, observation_time_utc)`. This blocks duplicate rows for the same location and observation timestamp regardless of how many times the raw feed is ingested.
   - Each ingestion_batch row is uniquely identified by `(location_id, fetched_at_utc, raw_file_name)` so the same raw file cannot be registered twice.

2. **Merge logic**
   - load_weather_data.py performs `INSERT ... ON CONFLICT` when writing hourly observations. If the record already exists, the script overwrites the stored metrics with the new values and records the latest ingestion batch id and update timestamp.
   - This approach keeps only the newest facts per observation while still preserving lineage through ingestion_batch.

3. **Handling updates vs. late-arriving data**
   - Reprocessing a file simply reuses its ingestion_batch row, leaving hourly measurements unchanged because the data is identical.
   - If an updated feed supplies new values for an existing `(location_id, observation_time_utc)` pair, the upsert updates the measurement in place and refreshes the `record_updated_at_utc` timestamp so downstream jobs can detect the change.

4. **Operational notes**
   - To audit duplicates, compare hourly_measurement records grouped by observation_time_utc and ingestion_batch_id. Only a single row should exist per unique observation.
   - If full historical revisions are required later, a slowly changing dimension pattern can be introduced by versioning hourly observations instead of updating in place. The current schema favors the most recent truth for each timestamp.
