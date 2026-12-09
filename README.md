# Mercado Lens – BI rendszer az Olist brazil e-kereskedelmi piactérre

Üzleti intelligencia nagyházi. A rendszer az Olist rendelési adatait (Kaggle) négy külső forrással
(Olist marketing funnel, IBGE SIDRA, Brazil Központi Bank, Nager.Date) kapcsolja össze, és három
üzleti kérdéskörre válaszol: mi rontja a vásárlói elégedettséget, hol van kiaknázatlan piac, és
hogyan várható az értékesítés alakulása.

A specifikáció: [docs/specifikacio.pdf](docs/specifikacio.pdf), a részletes terv: [docs/megvalositasi_terv.md](docs/megvalositasi_terv.md),
a dokumentáció: [docs/dokumentacio.pdf](docs/dokumentacio.pdf) (forrása: [docs/dokumentacio.md](docs/dokumentacio.md)).

```
Kaggle zip ──► source (szimulált operatív rendszer)
                  │  napi partíció (as-of szelet)
                  ▼
API-k (dlt) ──► raw ──GX──► staging ──► intermediate ──► mart ──dbt teszt──► Superset
                                                         │                  Python elemzések ──► analysis
                                                         └──► Elasticsearch ──► Kibana
```

## Indítás

Előfeltétel: Docker Desktop (WSL2), legalább ~7 GB memória a Dockernek.

```bash
cp .env.example .env        # igény szerint állítsd a visszajátszás kezdetét és sebességét
docker compose up -d --build
```

Ezután minden magától történik:

1. a Dagster szenzora (`replay_sensor`) elindítja az **inicializálást** (Kaggle-letöltés, referenciatáblák,
   API-k, városnév-feloldás – kb. 1 perc);
2. egy futásban (`bootstrap_job`) betölti a **kezdőállapotot** (a `REPLAY_START` előtti teljes előzményt – kb. 4–5 perc);
3. lefuttatja az **elemzéseket**, majd `REPLAY_INTERVAL_SECONDS`-enként **egy napot visszajátszik**;
4. a `superset-init` konténer megvárja a táblákat, és létrehozza az 5 dashboardot; a `kibana-init`
   betölti a Kibana-objektumokat.

| Felület | Cím | Belépés |
|---|---|---|
| Dagster (pipeline, lineage, ellenőrzések) | http://localhost:3000 | – |
| Superset (üzleti dashboardok) | http://localhost:8088 | `admin` / `admin` |
| Kibana (szövegelemzés) | http://localhost:5601/app/dashboards#/view/mercado-reviews | – |
| Elasticsearch | http://localhost:9200 | – |
| PostgreSQL (`dwh`) | `localhost:5433` | `bi` / `bi_password` |

Leállítás: `docker compose down` (az adatok megmaradnak), teljes törlés: `docker compose down -v`.

### Beállítások (`.env`)

| Változó | Alap | Jelentés |
|---|---|---|
| `REPLAY_START` | `2017-01-01` | az első élőben visszajátszott nap; az ez előtti napok egyszerre töltődnek |
| `REPLAY_END` | `2018-08-31` | az utolsó visszajátszott nap (utána az Olist-adat kiugróan ritka) |
| `REPLAY_INTERVAL_SECONDS` | `60` | ennyi időnként lép a szenzor egy napot |
| `OFFLINE` | `0` | `1`: csak a `data/` mappában cache-elt Kaggle-zipből és API-pillanatképekből tölt |

A specifikáció szerinti teljes visszajátszás (2017-01-01-től, percenként egy nap) kb. 10 óra.
**Bemutatóhoz** érdemes későbbről indulni, pl. `REPLAY_START=2018-08-01`: ekkor 2018. július végéig
minden egyben töltődik be, és élőben az utolsó hónap megy le.

## Mit érdemes megnézni (bemutató-forgatókönyv)

1. **Dagster → Assets → Global asset lineage:** a teljes adatút a Kaggle-forrástól a dashboardok tábláiig;
   a `raw/*` assetek a napi szeletek, a dbt modellek és tesztjeik assetként/ellenőrzésként látszanak.
2. **Dagster → Overview → Sensors → `replay_sensor`:** kb. percenként egy `daily_job` futás egy napi partícióra
   (egy nap feldolgozása ~40 mp, a teljes ciklus ~63 mp).
   Egy futás: napi szelet → Great Expectations kapu → `dbt build` (modellek + tesztek) → Elasticsearch.
3. **Superset → 1. Értékesítés:** KPI-k, heti bevétel nominálisan és reálértéken, térkép, kategóriák.
   A dashboard percenként frissül, így a visszajátszás élőben látszik. Lefúrás: a „Bevétel régiónként és
   államonként” táblán jobb klikk → *Drill by* → `customer_city` → `seller_id`. Egy diagramelemre kattintva keresztszűrés.
4. **Superset → 2. Logisztika és elégedettség:** késési sávok × értékelés (dózisfüggés), regresszió.
5. **Superset → 3. Piac és előrejelzés:** rendelés/1000 fő, GDP-hez mért potenciál, heti előrejelzés
   az alapmodellekkel összevetve.
6. **Superset → 4. Vásárlók és marketing:** RFM, klaszterek, lead-tölcsér, csatornák.
7. **Kibana:** a negatív, a késett és a pozitív értékelésekre jellemző 2–3 szavas kifejezések
   (`significant_terms`) portugálul és magyarul, Discover mentett keresés. A magyar fordítást a DeepL adja:
   `python scripts/translate_phrases.py` (DeepL-kulcs kell a `.env`-ben: `DEEPL_API_KEY=...`), utána
   `docker compose up -d --build`; a következő indexelő futás magától újraépíti az indexet. A fordítások a
   `pipeline/mercado_lens/data/review_phrases_hu.csv` fájlban vannak, a pipeline futásához nem kell kulcs.
8. **Hibakezelés élőben:** a legegyszerűbb parancssorból: `python scripts/launch_day.py 2018-08-16 --fault`.
   Ugyanez a felületen: Dagster → Jobs → `daily_job` → Launchpad, válassz egy már feldolgozott
   partíciót, és add meg ezt a konfigurációt:

   ```yaml
   ops:
     olist_daily_events:
       config:
         inject_fault: true
   ```

   A szándékosan elrontott adag megbukik a GX-kapun (`gx_order_reviews`, `gx_order_items`): semmi nem
   kerül a raw rétegbe, a dbt és az Elasticsearch lépés nem fut le, a szenzor megáll, a dashboardok a
   legutóbbi ellenőrzött állapotot mutatják. A bukás megjelenik a **5. Adatminőség** dashboardon.
   Folytatás: `python scripts/launch_day.py 2018-08-16` (ugyanaz a partíció `inject_fault` nélkül); a szenzor
   a sikeres futás után magától továbblép.
9. **Backfill:** Dagster → Assets → jelölj ki asseteket → *Materialize* → tetszőleges partíció(k).
   A betöltés idempotens (kulcs szerinti merge), ugyanaz a nap kétszer ugyanazt az állapotot adja.

## A hat ETL job

| # | Job | Hol | Mit csinál |
|---|---|---|---|
| 1 | Kaggle-betöltés | `assets/kaggle.py`, `replay.py` | zip → `source`; napi as-of szelet → `raw` (dlt merge) |
| 2 | API-betöltés | `assets/apis.py` | BCB, IBGE, Nager → `raw` (dlt incremental + merge, pillanatkép-cache) |
| 3 | Tisztítás | `dbt/models/staging` | típusok, duplikált értékelések, hiányzó dátumok, kategóriák, karantén |
| 4 | Dúsítás | `assets/entity_resolution.py`, `dbt/models/intermediate` | városnév-entitásfeloldás, golden irányítószám, PostGIS-távolság, árfolyam, infláció, SCD2 |
| 5 | Csillagséma és KPI-k | `dbt/models/marts` | 4 tény, 5 dimenzió, RFM, késési sávok, potenciál, tölcsér |
| 6 | Szövegindexelés | `assets/search.py` | értékelések → Elasticsearch (portugál elemző) |

Az elemzések (`assets/analysis`, `analytics.py`) a `mart` táblákból az `analysis` sémába számolnak.

## Fejlesztés és tesztelés

A Python-környezetet az `uv` kezeli (`pipeline/uv.lock`, Python 3.13):

```bash
cd pipeline
uv sync                                  # helyi környezet a lock-fájl szerint
uv run pytest -m "not integration"       # egységtesztek (adatbázis nélkül)
uv run pytest                            # + integrációs, regressziós, teljesítményteszt (futó stack kell)
uv run dbt build --project-dir dbt --profiles-dir dbt     # dbt modellek + tesztek kézzel
cd .. && python scripts/system_check.py  # rendszerteszt: szolgáltatások, dashboardok, diagramok
python -m unittest tests.test_api_smoke -v                 # API smoke teszt (internet kell)
```

| Teszttípus | Hol | Mit ellenőriz |
|---|---|---|
| Egység | `pipeline/tests/test_replay.py`, `test_cities.py`, `test_transforms.py`, `test_analytics.py` | as-of maszkolás, szenzorlogika, városnév-illesztés, API-átalakítók, GX-határok, elemzések szintetikus adaton, „nem lát a jövőbe” az előrejelzés |
| Integrációs | `pipeline/tests/test_integration.py` | idempotencia (sorszám + ellenőrzőösszeg), késve érkező adat, SCD2, PostGIS, árfolyam-pótlás, ES ↔ tény |
| Regressziós | `pipeline/tests/test_regression.py` | havi KPI-k egyeznek a Kaggle CSV-kből függetlenül számolt „golden” értékekkel |
| Teljesítmény | `pipeline/tests/test_regression.py` | egy napi partíció mediánja < 60 mp |
| Rendszer | `scripts/system_check.py` | minden szolgáltatás egészséges, 5 dashboard, minden diagram lekérdezhető |
| Adatminőség | `checks/gx.py`, `dbt/models/**/*.yml`, `dbt/tests` | GX a beérkező adagon, dbt tesztek a kész táblákon |
| API smoke | `tests/test_api_smoke.py` | a források elérhetők |

A notebook (`notebooks/kovetkeztetesek.ipynb`) csak megjelenít; újragenerálás és futtatás:

```bash
cd pipeline
uv run python ../notebooks/build_notebook.py
uv run jupyter nbconvert --to notebook --execute --inplace ../notebooks/kovetkeztetesek.ipynb
uv run jupyter lab ../notebooks
```

A Superset-dashboardok és a Kibana-objektumok kódból készülnek (`superset/bootstrap_dashboards.py`,
`kibana/build_objects.py`); újraépítés: `docker compose run --rm superset-init`, illetve
`python kibana/build_objects.py && docker compose run --rm kibana-init`.

## Windows / WSL2 megjegyzések

- Rövid elérési útra csomagold ki (pl. `C:\mercado-lens`): a helyi Python-környezet egyes csomagjainak
  (Great Expectations) fájlútvonalai hosszúak, és a Windows 260 karakteres korlátjába ütközhetnek.
  A Dockeres futtatást ez nem érinti.
- A Docker Desktop WSL2-motorja alapból a gépi memória felét kapja; ha kevés, emeld a
  `%UserProfile%\.wslconfig` fájlban (`[wsl2]` / `memory=9GB`), majd `wsl --shutdown`.
- Az Elasticsearch `vm.max_map_count=262144` értéket vár. A Docker Desktop újabb verziói beállítják;
  ha az ES nem indul, futtasd: `powershell -File scripts/wsl-setup.ps1`.
- A konténerben futó szkriptek LF sorvégűek (`.gitattributes`).
- Az Elasticsearch biztonsági rétege ki van kapcsolva (`xpack.security.enabled=false`), a jelszavak a
  `.env`-ben vannak: ez helyi demó, éles környezetben nem így lenne.
