# Weather Environment Monitor

This project is like a weather detective. It watches the sky over Mumbai every hour, keeps all the clues in neat notebooks, and shares easy-to-read reports so anyone can understand what is happening outside.

## Big Idea in Plain Words
- **Collect** weather updates from the Open-Meteo service using a small Python robot.
- **Store** every raw file safely in Snowflake so nothing is lost.
- **Clean and check** each number to make sure it looks real (no negative rain storms!).
- **Share** the tidy results so dashboards can tell friendly stories about the weather.

## How the pieces talk to each other
```mermaid
graph TD
    A[Python Ingestion Script] -->|Secure HTTPS + hidden secrets| B[(Snowflake Stage)]
    B --> C[RAW_LANDING.WEATHER_RAW]
    C --> D{SP_PROCESS_WEATHER_RAW}
    D -->|Good data| E[(ODS_3NF.HOURLY_MEASUREMENT)]
    D -->|Needs a fix| F[(ODS_3NF.MEASUREMENT_QUALITY_ISSUES)]
    E --> G{SP_REFRESH_WEATHER_STAR}
    G --> H[(Star Schema Dimensions)]
    G --> I[(FACT_WEATHER_HOURLY)]
    H --> J[Charts]
    I --> J
```

Think of it like a kitchen:
- The **Python script** brings in fresh ingredients (weather files).
- **Snowflake** is the fridge and oven that store and cook the data.
- The **quality table** is where we put any ingredients that look strange until someone checks them.
- The **star tables** are the yummy dishes ready to serve on a dashboard table.

## What is inside the project
- [ingest.py](ingest.py) grabs new weather data. It reads the secret key from an environment variable so the key never lives in Git.
- [data/raw](data/raw) keeps the downloaded JSON files.
- [snowflake/create_star_schema.sql](snowflake/create_star_schema.sql) builds every database table, including a special parking lot for suspicious numbers.
- [snowflake/pipeline_procedures.sql](snowflake/pipeline_procedures.sql) is a set of helpers that moves raw data to clean tables and then to the star schema.
- [snowflake/task_schedule.sql](snowflake/task_schedule.sql) tells Snowflake to repeat the job on a schedule.
- [docs](docs) stores extra guides: an ER diagram, the star model, dedup rules, and a video script.

## Step-by-step guide
1. **Prepare your computer**
   - Install Python 3.11 or newer.
   - Run `pip install -r requirements.txt` to fetch the libraries.
   - Save your API information without typing it into code:
     - PowerShell example: `setx WEATHER_API_KEY "your_key_here"`
     - If you use a different host, set `WEATHER_API_HOST` the same way.
2. **Collect some weather**
   - Run `python ingest.py`.
   - A new file appears inside `data/raw` with a timestamp in its name.
3. **Set up Snowflake**
   - Open [snowflake/create_star_schema.sql](snowflake/create_star_schema.sql) in the Snowflake worksheet and run it to create databases, stages, tables, and the quality log.
   - Upload your fresh JSON file with `PUT file://data/raw/weather_*.json @RAW_LANDING.WEATHER_STAGE`.
   - Run these stored procedures in order:
     1. `CALL RAW_LANDING.SP_LOAD_WEATHER_STAGE();`
     2. `CALL ODS_3NF.SP_PROCESS_WEATHER_RAW();`
     3. `CALL STAR_DM.SP_REFRESH_WEATHER_STAR();`
4. **Let Snowflake do it automatically**
   - Execute [snowflake/task_schedule.sql](snowflake/task_schedule.sql) after replacing the warehouse name with one you own.
   - Check progress with `SHOW TASKS IN DATABASE WEATHER_ANALYTICS_DB;`.
5. **Look at the results**
   - Query `STAR_DM.FACT_WEATHER_HOURLY` and join to the dimensions to build charts, pivot tables, or dashboards.

## Data quality made simple
- Rain, wind, and humidity numbers must be realistic. If they are not, the row moves to `ODS_3NF.MEASUREMENT_QUALITY_ISSUES` so you can review it later.
- Every observation is unique for a location and time, so there are no double entries.
- Rows that pass the checks live in `ODS_3NF.HOURLY_MEASUREMENT` and then feed the fact table.

## Keeping secrets safe
- Never type API keys into files. `ingest.py` only reads keys from environment variables.
- In the cloud, store keys in a secret manager (Azure Key Vault, AWS Secrets Manager, or Snowflake secrets) and grant the smallest role that still gets the job done.

## Automatic running
- Snowflake tasks run in a chain: load stage, process data, refresh star.
- You can also trigger the same stored procedures from Azure Data Factory, AWS Step Functions, or any scheduler you like.

## What we learned along the way
- Weather JSON arrays need careful handling so the time, temperature, and other lists stay lined up.
- Type 2 history on locations means you can see how details change without losing old information.
- Making a quarantine table keeps dashboards neat while still telling us when the sensor data looks odd.

## Ready for show and tell
- Follow [docs/video_demo_script.md](docs/video_demo_script.md) for a friendly five minute demo that walks through data collection, Snowflake processing, automation, and the final dashboards.
