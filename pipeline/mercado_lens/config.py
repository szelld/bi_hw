"""Környezeti beállítások egy helyen. Konténerben a Compose adja, helyben a .env alapértékei."""
from __future__ import annotations

import os
from datetime import date
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
PIPELINE_DIR = PACKAGE_DIR.parent

POSTGRES_USER = os.getenv("POSTGRES_USER", "bi")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "bi_password")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5433")
DWH_DB = os.getenv("DWH_DB", "dwh")

ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
REVIEWS_INDEX = os.getenv("REVIEWS_INDEX", "reviews")

DATA_DIR = Path(os.getenv("DATA_DIR", PIPELINE_DIR.parent / "data"))
SNAPSHOT_DIR = DATA_DIR / "api_snapshots"
KAGGLE_DIR = DATA_DIR / "kaggle"

DBT_PROJECT_DIR = Path(os.getenv("DBT_PROJECT_DIR", PIPELINE_DIR / "dbt"))

OFFLINE = os.getenv("OFFLINE", "0") == "1"
API_REFRESH = os.getenv("API_REFRESH", "0") == "1"

# A visszajátszás határai. Az Olist első rendelése 2016-09-04-i; 2018-08-31 után alig van adat.
PARTITION_START = date(2016, 9, 1)
REPLAY_START = date.fromisoformat(os.getenv("REPLAY_START", "2017-01-01"))
REPLAY_END = date.fromisoformat(os.getenv("REPLAY_END", "2018-08-31"))
REPLAY_INTERVAL_SECONDS = int(os.getenv("REPLAY_INTERVAL_SECONDS", "60"))

RAW_SCHEMA = os.getenv("RAW_SCHEMA", "raw")


def dwh_url(driver: str = "postgresql+psycopg2") -> str:
    return f"{driver}://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{DWH_DB}"
