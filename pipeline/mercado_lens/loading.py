"""dlt-betöltés a raw rétegbe: kulcs szerinti merge (ugyanaz az adag kétszer = ugyanaz az állapot)."""
from __future__ import annotations

from datetime import date, datetime, timezone

import dlt
from sqlalchemy import create_engine, text

from . import config


def _pipeline(name: str, dataset: str):
    return dlt.pipeline(
        pipeline_name=f"{name}_{dataset}",
        destination=dlt.destinations.postgres(credentials=config.dwh_url("postgresql")),
        dataset_name=dataset,
        progress=None,
    )


def merge_tables(
    tables: dict[str, list[dict]],
    primary_keys: dict[str, tuple[str, ...]],
    columns: dict[str, tuple[str, ...]],
    replay_day: date,
    dataset: str | None = None,
    pipeline_name: str = "olist_daily",
) -> dict[str, int]:
    """Szöveges oszlopú táblák merge-betöltése; minden sor `_loaded_at` és `_replay_day` jelzőt kap.

    Az oszloptípusokat előre megadjuk, így a csupa NULL oszlop (pl. még ki nem szállított
    rendelések dátuma) és az üres adag is létrehozza a teljes táblát.
    """
    dataset = dataset or config.RAW_SCHEMA
    loaded_at = datetime.now(timezone.utc)
    resources = []
    for name, rows in tables.items():
        if not rows:
            # a dlt üres adagból nem hoz létre táblát; a dbt forrásainak viszont létezniük kell
            _ensure_table(dataset, name, columns[name])
            continue
        hints = {c: {"data_type": "text", "nullable": c not in primary_keys[name]} for c in columns[name]}
        hints["_loaded_at"] = {"data_type": "timestamp", "nullable": False}
        hints["_replay_day"] = {"data_type": "date", "nullable": False}
        stamped = [dict(row, _loaded_at=loaded_at, _replay_day=replay_day) for row in rows]
        resources.append(
            dlt.resource(
                stamped,
                name=name,
                write_disposition="merge",
                primary_key=list(primary_keys[name]),
                columns=hints,
            )
        )
    if resources:
        info = _pipeline(pipeline_name, dataset).run(resources)
        info.raise_on_failed_jobs()
    return {name: len(rows) for name, rows in tables.items()}


def _ensure_table(dataset: str, name: str, columns: tuple[str, ...]) -> None:
    """Üres tábla a dlt által használt szerkezettel (a későbbi merge ebbe tölt)."""
    cols = ", ".join(f'"{c}" varchar' for c in columns)
    ddl = (
        f'create table if not exists "{dataset}"."{name}" ({cols}, '
        '"_loaded_at" timestamp with time zone not null, "_replay_day" date not null, '
        '"_dlt_load_id" varchar not null, "_dlt_id" varchar not null)'
    )
    with create_engine(config.dwh_url()).begin() as conn:
        conn.execute(text(f'create schema if not exists "{dataset}"'))
        conn.execute(text(ddl))
