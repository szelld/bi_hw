"""Kapcsolatok: adattárház (SQLAlchemy) és Elasticsearch."""
from __future__ import annotations

from functools import lru_cache

import pandas as pd
from elasticsearch import Elasticsearch
from sqlalchemy import Engine, create_engine, text

from . import config


@lru_cache(maxsize=1)
def engine() -> Engine:
    return create_engine(config.dwh_url(), pool_pre_ping=True)


def read_sql(sql: str, **params) -> pd.DataFrame:
    with engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


def execute(sql: str, **params) -> None:
    with engine().begin() as conn:
        conn.execute(text(sql), params)


def scalar(sql: str, **params):
    with engine().connect() as conn:
        return conn.execute(text(sql), params).scalar()


def write_table(df: pd.DataFrame, table: str, schema: str) -> int:
    """Egy tranzakcióban cseréli a táblát, így az olvasók sosem látnak fél állapotot."""
    with engine().begin() as conn:
        conn.execute(text(f"create schema if not exists {schema}"))
        df.to_sql(table, conn, schema=schema, if_exists="replace", index=False, chunksize=5000, method="multi")
    return len(df)


def elasticsearch() -> Elasticsearch:
    return Elasticsearch(config.ELASTICSEARCH_URL, request_timeout=60)
