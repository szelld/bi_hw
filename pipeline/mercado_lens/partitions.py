"""Napi partíciók: egy partíció = egy visszajátszott nap."""
from __future__ import annotations

from datetime import date

from dagster import DailyPartitionsDefinition

from . import config

# Az end_date kizáró: az utolsó partíció 2018-08-31.
daily_partitions = DailyPartitionsDefinition(start_date=config.PARTITION_START.isoformat(), end_date="2018-09-01")


# Kezdőállapot: a futás a partíció napjáig (D) MINDEN korábbi eseményt betölt, D végi állapotban.
LOAD_FROM_TAG = "mercado/load_from"


def partition_bounds(context) -> tuple[date, date]:
    """A futás által feldolgozott napok [start, end] tartománya.

    - normál napi futás: start == end == a partíció napja;
    - tartományos backfill (Dagster-felületről): a kijelölt partíciótartomány;
    - kezdőállapot (LOAD_FROM_TAG): a megadott naptól a partíció napjáig. Ezt szándékosan nem
      700 partíciós tartományfutásként indítjuk: a Dagster partíciónként és assetenként külön
      eseményt naplózna (~40 ezer), ami nagyságrendekkel lassabb, mint maga a betöltés.
    """
    key_range = context.partition_key_range
    start, end = date.fromisoformat(key_range.start), date.fromisoformat(key_range.end)
    load_from = context.run.tags.get(LOAD_FROM_TAG)
    if load_from:
        start = min(start, date.fromisoformat(load_from))
    return start, end
