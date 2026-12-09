"""Dagster belépési pont: assetek, jobok, szenzor, erőforrások."""
from dagster import Definitions

from .assets.analysis import analysis_assets
from .assets.apis import api_daily_rates, api_reference
from .assets.dbt import dbt_models, dbt_resource
from .assets.entity_resolution import city_resolution  # noqa: I001
from .assets.kaggle import olist_daily_events, olist_reference, olist_source
from .assets.search import reviews_search_index
from .jobs import analysis_job, bootstrap_job, daily_job, init_job
from .sensors import replay_sensor

defs = Definitions(
    assets=[
        olist_source,
        olist_reference,
        olist_daily_events,
        api_reference,
        api_daily_rates,
        city_resolution,
        dbt_models,
        reviews_search_index,
        *analysis_assets,
    ],
    jobs=[init_job, bootstrap_job, daily_job, analysis_job],
    sensors=[replay_sensor],
    resources={"dbt": dbt_resource},
)
