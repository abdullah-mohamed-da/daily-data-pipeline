"""Static configuration for the daily weather pipeline.

Everything that decides *what* the pipeline reads and *where* it writes lives
here, so the layer modules stay free of magic values.
"""
from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("PIPELINE_DATA_DIR") or (REPO_ROOT / "data"))

BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

# Open-Meteo forecast endpoint: no API key, no account, plain GET returning JSON.
API_URL = "https://api.open-meteo.com/v1/forecast"
DAILY_VARIABLES = (
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "wind_speed_10m_max",
)
# Each run re-reads the last 7 days plus today. Re-reading an overlap is what
# makes deduplication in the silver layer a real requirement rather than a toy.
PAST_DAYS = 7
FORECAST_DAYS = 1
REQUEST_TIMEOUT_SECONDS = 30

LOCATIONS = (
    {
        "location_id": "cairo-eg",
        "location_name": "Cairo",
        "country": "Egypt",
        "latitude": 30.0444,
        "longitude": 31.2357,
        "timezone": "Africa/Cairo",
    },
    {
        "location_id": "alexandria-eg",
        "location_name": "Alexandria",
        "country": "Egypt",
        "latitude": 31.2001,
        "longitude": 29.9187,
        "timezone": "Africa/Cairo",
    },
)

# Accepted ranges for the data quality gate. Anything outside these is a bug in
# the source or in the parsing, not something to average away.
VALUE_RANGES = {
    "temp_max_c": (-20.0, 60.0),
    "temp_min_c": (-30.0, 55.0),
    "temp_range_c": (0.0, 60.0),
    "precipitation_mm": (0.0, 500.0),
    "wind_speed_max_kmh": (0.0, 300.0),
}

# Columns that must never be null in the silver and fact tables.
REQUIRED_COLUMNS = ("date", "location_id")
