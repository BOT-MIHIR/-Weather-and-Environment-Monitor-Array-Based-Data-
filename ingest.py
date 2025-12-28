import requests
import json
import time
import os
from datetime import datetime

BASE_URL = "https://api.open-meteo.com/v1/forecast"

# Read API token from environment to keep secrets out of source control.
API_KEY = os.getenv("WEATHER_API_KEY")
API_HOST = os.getenv("WEATHER_API_HOST", BASE_URL)

PARAMS = {
    "latitude": 19.0760,
    "longitude": 72.8777,
    "hourly": [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "windspeed_10m"
    ],
    "timezone": "Asia/Kolkata"
}

OUTPUT_DIR = "data/raw"
MAX_RETRIES = 3
BACKOFF_SECONDS = 5


def fetch_weather_data():
    for attempt in range(MAX_RETRIES):
        try:
            headers = {}
            if API_KEY:
                headers["Authorization"] = f"Bearer {API_KEY}"

            response = requests.get(API_HOST, params=PARAMS, headers=headers, timeout=10)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"Attempt {attempt + 1} failed: {e}")
            time.sleep(BACKOFF_SECONDS * (attempt + 1))

    raise Exception("Failed to fetch data after multiple retries")


def save_raw_json(data):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    timestamp = datetime.utcnow().strftime("%Y-%m-%d_%H-%M-%S")
    filename = f"weather_{timestamp}.json"
    filepath = os.path.join(OUTPUT_DIR, filename)

    with open(filepath, "w") as f:
        json.dump(data, f, indent=2)

    print(f"Raw weather data saved at: {filepath}")


if __name__ == "__main__":
    weather_json = fetch_weather_data()
    save_raw_json(weather_json)
