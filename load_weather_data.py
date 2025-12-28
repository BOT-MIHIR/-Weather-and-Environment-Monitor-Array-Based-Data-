"""Load raw Open-Meteo JSON exports into the relational warehouse tables.

Usage example:
    python load_weather_data.py --db-path data/weather.db --raw-dir data/raw

By default the script expects the create_tables.sql DDL to have been run
against the target SQLite database.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Iterable, Iterator
from zoneinfo import ZoneInfo

UTC = ZoneInfo("UTC")
WINDSPEED_KMH_TO_MS = 1000.0 / 3600.0


@dataclass
class HourlyRecord:
    observation_time_utc: str
    temperature_c: float | None
    relative_humidity_pct: int | None
    precipitation_mm: float | None
    windspeed_ms: float | None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load weather JSON into SQLite tables")
    parser.add_argument(
        "--db-path",
        type=Path,
        default=Path(os.getenv("WEATHER_DB_PATH", "data/weather.db")),
        help="Path to the SQLite database file",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory that stores raw weather_*.json files",
    )
    parser.add_argument(
        "--single-file",
        type=Path,
        help="Optional single JSON file to load instead of scanning a directory",
    )
    return parser.parse_args()


def load_payload(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as fp:
        return json.load(fp)


def parse_observation_times(hourly_section: dict, timezone_name: str) -> Iterator[str]:
    tz = ZoneInfo(timezone_name)
    for raw_time in hourly_section.get("time", []):
        local_dt = datetime.strptime(raw_time, "%Y-%m-%dT%H:%M").replace(tzinfo=tz)
        yield local_dt.astimezone(UTC).isoformat(timespec="minutes")


def records_from_hourly(hourly_section: dict, timezone_name: str) -> Iterable[HourlyRecord]:
    observations = list(parse_observation_times(hourly_section, timezone_name))
    temps = hourly_section.get("temperature_2m", [])
    humidity = hourly_section.get("relative_humidity_2m", [])
    precipitation = hourly_section.get("precipitation", [])
    windspeed = hourly_section.get("windspeed_10m", [])

    total = min(len(observations), len(temps), len(humidity), len(precipitation), len(windspeed))
    for idx in range(total):
        wind_kmh = windspeed[idx]
        yield HourlyRecord(
            observation_time_utc=observations[idx],
            temperature_c=_to_float_or_none(temps[idx]),
            relative_humidity_pct=_to_int_or_none(humidity[idx]),
            precipitation_mm=_to_float_or_none(precipitation[idx]),
            windspeed_ms=_to_float_or_none(wind_kmh * WINDSPEED_KMH_TO_MS if wind_kmh is not None else None),
        )


def _to_float_or_none(value) -> float | None:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def _to_int_or_none(value) -> int | None:
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError):
        return None


def ensure_location(conn: sqlite3.Connection, latitude: float, longitude: float, timezone: str) -> int:
    cursor = conn.execute(
        """
        SELECT location_id
        FROM location
        WHERE latitude = ? AND longitude = ? AND timezone = ?
        """,
        (latitude, longitude, timezone),
    )
    row = cursor.fetchone()
    if row:
        return int(row[0])

    insert_cursor = conn.execute(
        """
        INSERT INTO location (latitude, longitude, timezone)
        VALUES (?, ?, ?)
        """,
        (latitude, longitude, timezone),
    )
    return int(insert_cursor.lastrowid)


def create_ingestion_batch(conn: sqlite3.Connection, location_id: int, raw_file: Path, fetched_at: str) -> int:
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO ingestion_batch (location_id, source_system, raw_file_name, fetched_at_utc)
        VALUES (?, ?, ?, ?)
        """,
        (location_id, "open-meteo", raw_file.name, fetched_at),
    )
    if cursor.lastrowid:
        return int(cursor.lastrowid)

    existing = conn.execute(
        """
        SELECT ingestion_batch_id
        FROM ingestion_batch
        WHERE location_id = ? AND raw_file_name = ? AND fetched_at_utc = ?
        """,
        (location_id, raw_file.name, fetched_at),
    ).fetchone()
    if not existing:
        raise RuntimeError("Unable to locate ingestion batch row")
    return int(existing[0])


def upsert_hourly_measurements(
    conn: sqlite3.Connection,
    location_id: int,
    batch_id: int,
    records: Iterable[HourlyRecord],
) -> int:
    total_written = 0
    for record in records:
        conn.execute(
            """
            INSERT INTO hourly_measurement (
                location_id,
                ingestion_batch_id,
                observation_time_utc,
                temperature_c,
                relative_humidity_pct,
                precipitation_mm,
                windspeed_ms,
                record_updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, datetime('now'))
            ON CONFLICT(location_id, observation_time_utc) DO UPDATE SET
                ingestion_batch_id = excluded.ingestion_batch_id,
                temperature_c = excluded.temperature_c,
                relative_humidity_pct = excluded.relative_humidity_pct,
                precipitation_mm = excluded.precipitation_mm,
                windspeed_ms = excluded.windspeed_ms,
                record_updated_at_utc = datetime('now')
            """,
            (
                location_id,
                batch_id,
                record.observation_time_utc,
                record.temperature_c,
                record.relative_humidity_pct,
                record.precipitation_mm,
                record.windspeed_ms,
            ),
        )
        total_written += 1
    return total_written


def infer_fetched_at(raw_file: Path) -> str:
    stem = raw_file.stem
    try:
        timestamp_part = stem.split("weather_")[1]
        fetched_dt = datetime.strptime(timestamp_part, "%Y-%m-%d_%H-%M-%S")
        return fetched_dt.replace(tzinfo=UTC).isoformat(timespec="seconds")
    except (IndexError, ValueError):
        mtime = datetime.utcfromtimestamp(raw_file.stat().st_mtime)
        return mtime.replace(tzinfo=UTC).isoformat(timespec="seconds")


def handle_file(conn: sqlite3.Connection, raw_file: Path) -> int:
    payload = load_payload(raw_file)
    latitude = float(payload["latitude"])
    longitude = float(payload["longitude"])
    timezone_name = payload["timezone"]

    location_id = ensure_location(conn, latitude, longitude, timezone_name)
    fetched_at = infer_fetched_at(raw_file)
    batch_id = create_ingestion_batch(conn, location_id, raw_file, fetched_at)

    hourly_section = payload.get("hourly", {})
    records = list(records_from_hourly(hourly_section, timezone_name))
    if not records:
        return 0

    written = upsert_hourly_measurements(conn, location_id, batch_id, records)
    conn.commit()
    return written


def discover_files(raw_dir: Path) -> Iterator[Path]:
    yield from sorted(raw_dir.glob("weather_*.json"))


def main() -> None:
    args = parse_args()

    target = args.single_file if args.single_file else None
    if target:
        files = [target]
    else:
        files = list(discover_files(args.raw_dir))

    if not files:
        raise SystemExit("No raw JSON files found to load")

    args.db_path.parent.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(args.db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON;")
        totals = 0
        for raw_file in files:
            written = handle_file(conn, raw_file)
            print(f"Loaded {written} hourly rows from {raw_file}")
            totals += written

    print(f"Finished loading {totals} hourly records into {args.db_path}")


if __name__ == "__main__":
    main()
