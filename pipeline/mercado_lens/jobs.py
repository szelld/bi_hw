"""Futtatható egységek. Minden job egy folyamatban fut (in-process): egy napi partíció így
gyorsabb, mint ha lépésenként külön folyamat indulna (a percenkénti visszajátszáshoz kell)."""
from dagster import AssetSelection, define_asset_job, in_process_executor

INIT_ASSETS = AssetSelection.groups("ingest_init")
ALL_WAREHOUSE = AssetSelection.groups("ingest_daily", "staging", "intermediate", "mart", "data_quality", "search")
# Naponta csak az változik, ami a napi szeletekre épül: a referencia-modelleket (földrajz,
# golden irányítószám, termék, eladó, seedek) nem építjük újra minden visszajátszott napon.
DAILY_ASSETS = AssetSelection.groups("ingest_daily").downstream() - AssetSelection.groups("analysis")

# Egyszer, induláskor: Kaggle-forrás, referenciatáblák, API-referenciaadatok, entitásfeloldás.
init_job = define_asset_job("init_job", selection=INIT_ASSETS, executor_def=in_process_executor)

# Kezdőállapot (és teljes újraépítés): napi szelet -> GX-kapu -> a TELJES dbt projekt -> Elasticsearch.
bootstrap_job = define_asset_job("bootstrap_job", selection=ALL_WAREHOUSE, executor_def=in_process_executor)

# Egy nap: napi szelet -> GX-kapu -> a napi adatra épülő dbt modellek és tesztjeik -> Elasticsearch.
daily_job = define_asset_job("daily_job", selection=DAILY_ASSETS, executor_def=in_process_executor)

# Elemzések és előrejelzés az `analysis` sémába.
analysis_job = define_asset_job(
    "analysis_job", selection=AssetSelection.groups("analysis"), executor_def=in_process_executor
)
