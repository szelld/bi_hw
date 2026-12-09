"""Rendszerteszt: `docker compose up` után minden szolgáltatás egészséges-e, és megvannak-e a
dashboardok. Csak a standard könyvtárat használja.

Futtatás:  python scripts/system_check.py
Kilépési kód: 0, ha minden ellenőrzés sikeres.
"""
import base64
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

DAGSTER = os.environ.get("DAGSTER_URL", "http://localhost:3000")
SUPERSET = os.environ.get("SUPERSET_URL", "http://localhost:8088")
KIBANA = os.environ.get("KIBANA_URL", "http://localhost:5601")
ELASTIC = os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200")
SUPERSET_USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
SUPERSET_PASSWORD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")

EXPECTED_DASHBOARDS = {"ertekesites", "logisztika", "piac", "vasarlok", "adatminoseg"}
EXPECTED_SCHEMAS = {"source", "raw", "staging", "intermediate", "mart", "quarantine", "analysis", "dq"}
results: list[tuple[bool, str, str]] = []


def http(url: str, data: dict | None = None, headers: dict | None = None):
    request = urllib.request.Request(url, headers={"Content-Type": "application/json", **(headers or {})},
                                     data=json.dumps(data).encode() if data is not None else None)
    with urllib.request.urlopen(request, timeout=30) as response:
        body = response.read().decode("utf-8")
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        return body


def check(name: str):
    def decorator(fn):
        try:
            detail = fn()
            results.append((True, name, str(detail)))
        except Exception as exc:  # a rendszerteszt minden hibát jelent, nem áll meg az elsőnél
            results.append((False, name, f"{type(exc).__name__}: {exc}"))
        return fn
    return decorator


def psql(sql: str) -> str:
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", os.environ.get("POSTGRES_USER", "bi"), "-d", "dwh", "-Atc", sql],
        capture_output=True, text=True, encoding="utf-8", timeout=60, check=True,
    )
    return out.stdout.strip()


@check("Docker Compose: minden hosszú életű szolgáltatás fut")
def _compose():
    out = subprocess.run(["docker", "compose", "ps", "--format", "json"], capture_output=True, text=True, encoding="utf-8", check=True).stdout
    rows = [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]
    services = {r["Service"]: (r.get("State"), r.get("Health", "")) for r in rows}
    for service in ("postgres", "elasticsearch", "kibana", "dagster-webserver", "dagster-daemon", "superset"):
        state, health = services.get(service, ("missing", ""))
        assert state == "running", f"{service}: {state}"
        assert health in ("", "healthy"), f"{service}: {health}"
    return ", ".join(sorted(services))


@check("PostgreSQL: sémák és PostGIS")
def _postgres():
    schemas = set(psql("select schema_name from information_schema.schemata").splitlines())
    assert EXPECTED_SCHEMAS <= schemas, f"hiányzik: {EXPECTED_SCHEMAS - schemas}"
    return "PostGIS " + psql("select postgis_version()").split()[0]


@check("Adattárház: csillagséma feltöltve")
def _marts():
    counts = psql(
        "select 'fact_order=' || (select count(*) from mart.fact_order) || ', fact_order_item=' || (select count(*) from mart.fact_order_item)"
        " || ', fact_review=' || (select count(*) from mart.fact_review) || ', fact_seller_lead=' || (select count(*) from mart.fact_seller_lead)"
        " || ', utolsó nap=' || (select max(replay_day_end) from dq.replay_log)"
    )
    assert "fact_order=0," not in counts, counts
    return counts


@check("Dagster: webszerver, szenzor, legutóbbi futások")
def _dagster():
    version = http(f"{DAGSTER}/server_info")["dagster_version"]
    runs = http(f"{DAGSTER}/graphql", {"query": "{ runsOrError(limit: 30) { ... on Runs { results { jobName status } } } }"})
    statuses = [r["status"] for r in runs["data"]["runsOrError"]["results"]]
    assert statuses, "még nem volt futás"
    return f"Dagster {version}; legutóbbi {len(statuses)} futás: {statuses.count('SUCCESS')} sikeres, {statuses.count('FAILURE')} hibás"


@check("Elasticsearch: reviews index")
def _elastic():
    health = http(f"{ELASTIC}/_cluster/health")["status"]
    assert health in ("green", "yellow"), health
    count = http(f"{ELASTIC}/reviews/_count")["count"]
    assert count > 0, "üres index"
    return f"állapot: {health}, {count} dokumentum"


@check("Kibana: elérhető, a mentett objektumok betöltve")
def _kibana():
    status = http(f"{KIBANA}/api/status")["status"]["overall"]["level"]
    assert status == "available", status
    found = http(f"{KIBANA}/api/saved_objects/_find?type=dashboard&type=visualization&type=search&per_page=100", headers={"kbn-xsrf": "true"})
    ids = {o["id"] for o in found["saved_objects"]}
    assert "mercado-reviews" in ids, "hiányzik a szövegelemző dashboard"
    return f"{len(ids)} mentett objektum"


def chart_query(params: dict, dataset_id: int) -> dict:
    """A diagram beállításaiból (oszlopok, mértékek, szűrők) összerakott lekérdezés.

    A REST API-n létrehozott diagramoknak nincs mentett lekérdezésük, ezért itt állítjuk össze:
    ez ugyanazokat az oszlopokat, mértékeket és SQL-szűrőket futtatja, mint a dashboard.
    """
    if params.get("query_mode") == "raw":
        columns, metrics = list(params.get("all_columns") or []), []
    elif params.get("viz_type", "").startswith("histogram"):
        columns, metrics = [params["column"]], []
    elif params.get("viz_type", "").startswith("bubble"):
        columns, metrics = [params["entity"]], [params["x"], params["y"], params["size"]]
    else:
        columns = [c for c in [params.get("x_axis"), params.get("entity")] if c] + list(params.get("groupby") or [])
        metrics = list(params.get("metrics") or ([params["metric"]] if params.get("metric") else []))
    where = " AND ".join(
        f"({f['sqlExpression']})" for f in params.get("adhoc_filters") or [] if f.get("expressionType") == "SQL"
    )
    query = {"columns": columns, "metrics": metrics, "filters": [], "extras": {"where": where}, "row_limit": 50,
             "is_timeseries": False, "orderby": []}
    return {"datasource": {"id": dataset_id, "type": "table"}, "force": True, "queries": [query],
            "result_format": "json", "result_type": "full"}


@check("Superset: elérhető, az 5 dashboard importálva, a diagramok lekérdezhetők")
def _superset():
    assert "OK" in str(http(f"{SUPERSET}/health"))
    token = http(f"{SUPERSET}/api/v1/security/login", {"username": SUPERSET_USER, "password": SUPERSET_PASSWORD, "provider": "db"})["access_token"]
    auth = {"Authorization": f"Bearer {token}"}
    dashboards = http(f"{SUPERSET}/api/v1/dashboard/?q=(page_size:100)", headers=auth)["result"]
    slugs = {d["slug"] for d in dashboards}
    assert EXPECTED_DASHBOARDS <= slugs, f"hiányzik: {EXPECTED_DASHBOARDS - slugs}"
    charts = http(f"{SUPERSET}/api/v1/chart/?q=(page_size:200)", headers=auth)["result"]
    failed, empty = [], []
    for chart in charts:
        detail = http(f"{SUPERSET}/api/v1/chart/{chart['id']}", headers=auth)["result"]
        params = json.loads(detail["params"])
        dataset_id = int(params["datasource"].split("__")[0])
        try:
            response = http(f"{SUPERSET}/api/v1/chart/data", chart_query(params, dataset_id), headers=auth)
            result = response["result"][0]
            if result.get("error"):
                failed.append(f"{chart['slice_name']}: {result['error'][:120]}")
            elif not result.get("data"):
                empty.append(chart["slice_name"])
        except urllib.error.HTTPError as exc:
            failed.append(f"{chart['slice_name']} (HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:160]})")
    assert not failed, f"{len(failed)} diagram lekérdezése hibás: {failed[:6]}"
    note = f"; adat nélkül: {empty}" if empty else ""
    return f"{len(slugs & EXPECTED_DASHBOARDS)} dashboard, {len(charts)} diagram – mind lekérdezhető{note}"


def main() -> int:
    width = max(len(name) for _, name, _ in results)
    for ok, name, detail in results:
        print(f"[{'OK ' if ok else 'HIBA'}] {name.ljust(width)}  {detail}")
    failed = [name for ok, name, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} ellenőrzés sikeres.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
