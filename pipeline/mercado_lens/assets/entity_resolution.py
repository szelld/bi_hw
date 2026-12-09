"""4. ETL job része – entitásfeloldás: városnév-változatok illesztése a hivatalos IBGE-listához."""
import pandas as pd
from dagster import AssetKey, MetadataValue, Output, asset

from .. import cities, resources
from .. import config as settings
from .kaggle import olist_source

# Minden (állam, normalizált városnév) változat, ahányszor az Olist tábláiban előfordul.
# A normalizálás SQL-ben történik, így a dbt modellek ugyanazzal a kulccsal tudnak csatlakozni.
_VARIANTS_SQL = """
with variants as (
    select geolocation_state as state, public.normalize_city(geolocation_city) as city_norm, count(*) as n
    from source.geolocation group by 1, 2
    union all
    select customer_state, public.normalize_city(customer_city), count(*) from source.customers group by 1, 2
    union all
    select seller_state, public.normalize_city(seller_city), count(*) from source.sellers group by 1, 2
)
select state, city_norm, sum(n)::bigint as n_rows from variants
where city_norm is not null group by 1, 2
"""


@asset(
    key=AssetKey(["raw", "city_resolution"]),
    group_name="ingest_init",
    deps=[olist_source, AssetKey(["raw", "ibge_population_city"])],
    description="Városnevek entitásfeloldása (normalizálás, állam szerinti blocking, rapidfuzz) az IBGE településlistájához.",
)
def city_resolution(context) -> Output[None]:
    official_rows = resources.read_sql(
        f"select code, name from {settings.RAW_SCHEMA}.ibge_population_city where year = 2017"
    ).to_dict("records")
    index = cities.build_official_index(official_rows)
    variants = resources.read_sql(_VARIANTS_SQL)

    records = []
    for row in variants.itertuples(index=False):
        match = cities.match_city(row.city_norm, index.get(row.state, {}))
        records.append(
            {
                "state": row.state,
                "city_norm": row.city_norm,
                "n_rows": int(row.n_rows),
                "ibge_code": match.ibge_code,
                "city_name": match.city_name,
                "match_score": match.score,
                "match_method": match.method,
                "candidate": match.candidate,
            }
        )
    result = pd.DataFrame(records)
    result["resolved_at"] = pd.Timestamp.now(tz="UTC")
    resources.write_table(result, "city_resolution", settings.RAW_SCHEMA)

    by_method = result.groupby("match_method").agg(változat=("city_norm", "count"), sor=("n_rows", "sum"))
    share = result.loc[result.match_method.isin(["exact", "fuzzy_auto"]), "n_rows"].sum() / result.n_rows.sum()
    context.log.info(f"Entitásfeloldás:\n{by_method}")
    return Output(
        None,
        metadata={
            "névváltozatok": len(result),
            "automatikusan feloldott sorok aránya": round(float(share), 4),
            "módszer szerint": MetadataValue.text(by_method.to_string()),
        },
    )
