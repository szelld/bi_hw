"""2. ETL job – API-betöltés dlt-vel (BCB árfolyam és infláció, IBGE népesség és GDP, Nager ünnepnapok).

Minden API-válasz pillanatképként a data/api_snapshots mappába mentődik; OFFLINE=1 esetén
(vagy ha a pillanatkép már megvan) innen tölt a rendszer, így internet nélkül is fut.
A visszajátszás alatt az árfolyamból és az inflációból csak a szimulált napig ismert
értékek kerülnek a raw rétegbe ("nem lát a jövőbe").
"""
import json
from datetime import date, datetime, timezone

import dlt
import pandas as pd
import requests
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    AssetSpec,
    BackfillPolicy,
    Failure,
    MaterializeResult,
    RetryPolicy,
    multi_asset,
)

from .. import config as settings
from ..checks import gx
from ..partitions import daily_partitions, partition_bounds

YEARS = (2016, 2017, 2018)
PERIOD = ("01/01/2016", "31/12/2018")

URLS = {
    "bcb_usd_brl": f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados?formato=json&dataInicial={PERIOD[0]}&dataFinal={PERIOD[1]}",
    "bcb_ipca": f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados?formato=json&dataInicial={PERIOD[0]}&dataFinal={PERIOD[1]}",
    "ibge_population_state": "https://apisidra.ibge.gov.br/values/t/6579/n3/all/v/9324/p/2016,2017,2018",
    "ibge_population_city": "https://apisidra.ibge.gov.br/values/t/6579/n6/all/v/9324/p/2017",
    "ibge_gdp_state": "https://apisidra.ibge.gov.br/values/t/5938/n3/all/v/37/p/2016,2017,2018",
    **{f"holidays_{y}": f"https://date.nager.at/api/v3/PublicHolidays/{y}/BR" for y in YEARS},
}

# átmeneti API-hiba: 3 próba, exponenciális várakozással
retry = RetryPolicy(max_retries=3, delay=5, backoff=None)
try:  # a Backoff enum helye verziófüggő
    from dagster import Backoff

    retry = RetryPolicy(max_retries=3, delay=5, backoff=Backoff.EXPONENTIAL)
except ImportError:  # pragma: no cover
    pass


def fetch_json(name: str):
    """Pillanatkép-első lekérés: a mentett válasz az elsődleges, az élő API csak ha nincs (vagy API_REFRESH=1)."""
    settings.SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    snapshot = settings.SNAPSHOT_DIR / f"{name}.json"
    if snapshot.exists() and (settings.OFFLINE or not settings.API_REFRESH):
        return json.loads(snapshot.read_text(encoding="utf-8"))["payload"]
    if settings.OFFLINE:
        raise Failure(f"OFFLINE=1, de nincs pillanatkép ehhez: {name} ({snapshot})")
    response = requests.get(URLS[name], timeout=120, headers={"User-Agent": "bi-pipeline"})
    response.raise_for_status()
    payload = response.json()
    snapshot.write_text(
        json.dumps(
            {"fetched_at": datetime.now(timezone.utc).isoformat(), "url": URLS[name], "payload": payload},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return payload


# ---------------------------------------------------------------- tiszta átalakítók (egységtesztelhetők)


def parse_bcb(payload: list[dict]) -> list[dict]:
    """BCB SGS: {"data": "dd/mm/yyyy", "valor": "3.2403"} -> {"date": ISO, "value": float}"""
    rows = []
    for item in payload:
        day, month, year = item["data"].split("/")
        rows.append({"date": f"{year}-{month}-{day}", "value": float(item["valor"])})
    return rows


def parse_sidra(payload: list[dict]) -> list[dict]:
    """IBGE SIDRA: az első sor fejléc; területkód (D1C), név (D1N), év (D3C), érték (V)."""
    rows = []
    for item in payload[1:]:
        value = item["V"]
        rows.append(
            {
                "code": item["D1C"],
                "name": item["D1N"],
                "year": int(item["D3C"]),
                "value": float(value) if value not in ("...", "-", "X", "") else None,
                "unit": item["MN"],
            }
        )
    return rows


def parse_holidays(payload: list[dict]) -> list[dict]:
    return [
        {
            "date": item["date"],
            "name": item["name"],
            "local_name": item["localName"],
            "is_national": bool(item.get("global", True)),
        }
        for item in payload
    ]


def known_as_of(fx: list[dict], ipca: list[dict], as_of: date) -> tuple[list[dict], list[dict]]:
    """A szimulált napig ismert értékek: árfolyam <= D; IPCA csak a D előtt lezárt hónapokra."""
    day = as_of.isoformat()
    month_start = as_of.replace(day=1).isoformat()
    return [r for r in fx if r["date"] <= day], [r for r in ipca if r["date"] < month_start]


# ---------------------------------------------------------------- dlt


def _pipeline(name: str):
    return dlt.pipeline(
        pipeline_name=f"{name}_{settings.RAW_SCHEMA}",
        destination=dlt.destinations.postgres(credentials=settings.dwh_url("postgresql")),
        dataset_name=settings.RAW_SCHEMA,
        progress=None,
    )


@dlt.resource(name="fx_usd_brl", write_disposition="merge", primary_key="date")
def fx_resource(rows: list[dict], cursor=dlt.sources.incremental("date", initial_value="2015-12-31")):
    """Napi USD/BRL árfolyam; növekményes a dátum szerint, merge a dátumkulcson."""
    yield from rows


@dlt.resource(name="ipca", write_disposition="merge", primary_key="date")
def ipca_resource(rows: list[dict], cursor=dlt.sources.incremental("date", initial_value="2015-12-31")):
    """Havi infláció (IPCA, %); növekményes a hónap szerint."""
    yield from rows


def raw_key(table: str) -> AssetKey:
    return AssetKey(["raw", table])


@multi_asset(
    specs=[
        AssetSpec(raw_key("fx_usd_brl"), group_name="ingest_daily",
                  description="BCB SGS 1: napi USD/BRL árfolyam a szimulált napig (dlt incremental + merge)."),
        AssetSpec(raw_key("ipca"), group_name="ingest_daily",
                  description="BCB SGS 433: havi infláció (IPCA) a szimulált nap előtt lezárt hónapokra."),
    ],
    partitions_def=daily_partitions,
    backfill_policy=BackfillPolicy.single_run(),
    retry_policy=retry,
    check_specs=[AssetCheckSpec("gx_fx_usd_brl", asset=raw_key("fx_usd_brl"), blocking=True)],
)
def api_daily_rates(context):
    _, end = partition_bounds(context)
    fx = [{"date": r["date"], "rate": r["value"]} for r in parse_bcb(fetch_json("bcb_usd_brl"))]
    ipca = [{"date": r["date"], "ipca_pct": r["value"]} for r in parse_bcb(fetch_json("bcb_ipca"))]
    fx, ipca = known_as_of(fx, ipca, end)

    result = gx.fx_suite(pd.DataFrame(fx, columns=["date", "rate"]))
    gx.persist([result], context.run_id, end)
    yield AssetCheckResult(
        asset_key=raw_key("fx_usd_brl"),
        check_name="gx_fx_usd_brl",
        passed=result.success,
        severity=AssetCheckSeverity.ERROR,
        metadata={"összegzés": result.summary()},
    )
    if not result.success:
        raise Failure(f"Az árfolyam-adag hibás: {result.summary()}")

    loaded_at = datetime.now(timezone.utc)
    for rows in (fx, ipca):
        for row in rows:
            row["_loaded_at"] = loaded_at
    info = _pipeline("bcb_rates").run([fx_resource(fx), ipca_resource(ipca)])
    info.raise_on_failed_jobs()
    yield MaterializeResult(
        asset_key=raw_key("fx_usd_brl"),
        metadata={"árfolyam-napok D-ig": len(fx), "utolsó árfolyamnap": fx[-1]["date"] if fx else "-"},
    )
    yield MaterializeResult(asset_key=raw_key("ipca"), metadata={"IPCA-hónapok D-ig": len(ipca)})


REFERENCE_TABLES = {
    "ibge_population_state": "IBGE SIDRA 6579: államonkénti becsült népesség (2016–2018).",
    "ibge_population_city": "IBGE SIDRA 6579: településenkénti népesség – a hivatalos településlista (5570).",
    "ibge_gdp_state": "IBGE SIDRA 5938: állami GDP folyó áron.",
    "holidays": "Nager.Date: brazil munkaszüneti napok.",
}
CHECK_TABLES = {"gx_population_state": "ibge_population_state", "gx_gdp_state": "ibge_gdp_state"}


@multi_asset(
    specs=[AssetSpec(raw_key(t), group_name="ingest_init", description=d) for t, d in REFERENCE_TABLES.items()],
    retry_policy=retry,
    check_specs=[AssetCheckSpec(name, asset=raw_key(table), blocking=True) for name, table in CHECK_TABLES.items()],
)
def api_reference(context):
    population_state = parse_sidra(fetch_json("ibge_population_state"))
    population_city = parse_sidra(fetch_json("ibge_population_city"))
    gdp_state = parse_sidra(fetch_json("ibge_gdp_state"))
    holidays = [row for year in YEARS for row in parse_holidays(fetch_json(f"holidays_{year}"))]

    checks = {
        "gx_population_state": gx.states_suite(
            "api_reference", "ibge_population_state",
            pd.DataFrame(population_state).rename(columns={"code": "uf_code"}), list(YEARS),
        ),
        "gx_gdp_state": gx.states_suite(
            "api_reference", "ibge_gdp_state", pd.DataFrame(gdp_state).rename(columns={"code": "uf_code"}), list(YEARS)
        ),
    }
    gx.persist(list(checks.values()), context.run_id, None)
    for name, result in checks.items():
        yield AssetCheckResult(
            asset_key=raw_key(CHECK_TABLES[name]),
            check_name=name, passed=result.success, severity=AssetCheckSeverity.ERROR,
            metadata={"összegzés": result.summary()},
        )
    failed = [r for r in checks.values() if not r.success]
    if failed:
        raise Failure("Az IBGE-adag hibás: " + " | ".join(r.summary() for r in failed))

    loaded_at = datetime.now(timezone.utc)

    def stamped(rows):
        return [dict(r, _loaded_at=loaded_at) for r in rows]

    info = _pipeline("api_reference").run(
        [
            dlt.resource(stamped(population_state), name="ibge_population_state", write_disposition="merge", primary_key=["year", "code"]),
            dlt.resource(stamped(population_city), name="ibge_population_city", write_disposition="merge", primary_key=["year", "code"]),
            dlt.resource(stamped(gdp_state), name="ibge_gdp_state", write_disposition="merge", primary_key=["year", "code"]),
            dlt.resource(stamped(holidays), name="holidays", write_disposition="merge", primary_key=["date", "name"]),
        ]
    )
    info.raise_on_failed_jobs()
    sizes = {
        "ibge_population_state": len(population_state),
        "ibge_population_city": len(population_city),
        "ibge_gdp_state": len(gdp_state),
        "holidays": len(holidays),
    }
    for table, rows in sizes.items():
        yield MaterializeResult(asset_key=raw_key(table), metadata={"sorok": rows})
