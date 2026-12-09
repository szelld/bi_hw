"""3–5. ETL job – a dbt modellek Dagster assetként (tisztítás, dúsítás, csillagséma és KPI-k).

A `dbt build` minden modellt a tesztjeivel együtt futtat: ha egy blokkoló teszt elbukik, a
ráépülő modellek kimaradnak, a Dagster-lépés hibára fut, és a rá épülő assetek (Elasticsearch,
elemzések) nem frissülnek – a dashboardok a legutóbbi ellenőrzött állapotot mutatják.
"""
from collections.abc import Mapping
from typing import Any

from dagster import AssetExecutionContext, AssetKey, BackfillPolicy
from dagster_dbt import DagsterDbtTranslator, DagsterDbtTranslatorSettings, DbtCliResource, DbtProject, dbt_assets

from .. import config as settings
from ..partitions import daily_partitions

dbt_project = DbtProject(project_dir=settings.DBT_PROJECT_DIR, profiles_dir=settings.DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()

GROUPS = {"staging": "staging", "intermediate": "intermediate", "marts": "mart", "quarantine": "data_quality", "dq": "data_quality"}


class MercadoTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            # a forrás kulcsa megegyezik a raw táblát előállító Python asset kulcsával
            return AssetKey(["raw", dbt_resource_props["name"]])
        return AssetKey(dbt_resource_props["name"])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        if dbt_resource_props["resource_type"] == "seed":
            return "staging"
        folder = dbt_resource_props.get("fqn", ["", ""])[1]
        return GROUPS.get(folder, "dbt")


translator = MercadoTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=True))


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=translator,
    partitions_def=daily_partitions,
    backfill_policy=BackfillPolicy.single_run(),
    name="dbt_models",
)
def dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    # A "mai napot" a modellek a raw.replay_state táblából olvassák (lásd a replay_day makrót).
    yield from dbt.cli(["build"], context=context).stream()


dbt_resource = DbtCliResource(project_dir=dbt_project)
