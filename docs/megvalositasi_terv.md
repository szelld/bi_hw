# Mercado Lens – Megvalósítási terv

Ez a dokumentum a specifikáció (`docs/specifikacio.pdf`) alapján részletezi, hogy a rendszer egyes részeit **mivel**, **hogyan** és **miért így** valósítjuk meg. A megvalósítás ebből a tervből indul; ha menet közben valami változik, ide írjuk vissza.

---

## 0. Áttekintés

### 0.1 Adatfolyam egy mondatban

A Kaggle-csomag egy szimulált „operatív rendszerbe” (`source` séma) kerül. Innen a Dagster naponként (napi partíció) kiveszi az adott napon történt eseményeket, és a `raw` rétegbe tölti őket. Mellé dlt-vel bejönnek az API-adatok. A dbt ezekből tisztított (`staging`), dúsított (`intermediate`) és csillagsémás (`mart`) táblákat épít. Az értékelésszövegek az Elasticsearch-be kerülnek. A `mart` táblákon futnak a Python elemzések, és ezekre épülnek a Superset és Kibana dashboardok.

```
Kaggle zip ──► source (szimulált operatív rendszer)
                  │  napi partíció (as-of szelet)
                  ▼
API-k (dlt) ──► raw ──GX──► staging ──► intermediate ──► mart ──dbt teszt──► Superset
                                                         │                  Python elemzések ──► analysis séma
                                                         └──► Elasticsearch ──► Kibana
```

### 0.2 Komponensek és szerepük

| Réteg | Eszköz | Miért ez |
|---|---|---|
| Orchestráció | Dagster | A tárgy döntési térképe (183. dia) adattárház- és dbt-központú pipeline-hoz ezt ajánlja. Napi partíciók = visszajátszás, blokkoló asset checkek = hibakezelés, a dbt modelleket assetként olvassa be. |
| Betöltés | dlt + Python | Növekményes betöltés, `merge` írásmód = idempotens (egy nap újrafuttatása nem duplikál). Sémát magától kezel. |
| Adattárház | PostgreSQL + PostGIS | Több író folyamat is írhat egyszerre (a DuckDB-vel ellentétben, ld. a tárgy 204. diáját). A Superset natívan olvassa. A PostGIS térbeli számításokat ad (távolság, térkép). |
| Transzformáció | dbt Core (dbt-postgres) | SQL modellek rétegekben, inkrementális materializáció, beépített tesztek, lineage és dokumentáció. |
| Adatminőség | Great Expectations + dbt tesztek | A tárgy két ellenőrzési pontot tanít: GX a beérkező adagon, dbt tesztek a kész táblán. |
| Szövegkeresés | Elasticsearch + Kibana | Portugál nyelvű szövegelemzés (stemming, stopszavak), aggregációk. A tárgy NoSQL- és Kibana-anyagát fedi le. |
| Elemzés | pandas, statsmodels, scikit-learn | Statisztikai tesztek, regresszió, klaszterezés, előrejelzés. |
| Riport | Apache Superset | Nyílt forrású, SQL-alapú, szűrés, keresztszűrés, lefúrás, térkép. |
| Környezet | Docker Compose + uv | Egy paranccsal indul; a Python-csomagverziók egy lock-fájlban rögzítve. |

### 0.3 Viszony a specifikációhoz

A specifikáció (`docs/specifikacio.pdf`) és ez a terv összhangban van (2026-11-08-án egyeztetve). A specifikáció tömören, ez a terv részletesen írja le ugyanazt. Ha a megvalósítás során valami eltér, mindkettőt frissíteni kell. A tényleges eltéréseket a 12. fejezet sorolja fel.

- **6 ETL job:** Kaggle-betöltés, API-betöltés, tisztítás, dúsítás, csillagséma és KPI-k, szövegindexelés.
- **A Jupyter csak bemutat**, a számítás a pipeline-ban fut (ld. 7. fejezet).

---

## 1. Repó-szerkezet

```
bi_hw/
├── docker-compose.yml          # minden szolgáltatás
├── .env.example                # beállítások (jelszavak, visszajátszási sebesség)
├── .gitattributes              # LF sorvég a shell- és SQL-fájloknak
├── README.md                   # indítás, bemutató forgatókönyv
├── pipeline/                   # Python-projekt (uv)
│   ├── pyproject.toml / uv.lock
│   ├── Dockerfile
│   ├── mercado_lens/
│   │   ├── definitions.py      # Dagster belépési pont
│   │   ├── partitions.py       # napi partíciók
│   │   ├── resources.py        # Postgres, Elasticsearch kapcsolatok
│   │   ├── assets/
│   │   │   ├── kaggle.py       # 1. job: Kaggle-forrás + napi szelet
│   │   │   ├── apis.py         # 2. job: dlt API-források
│   │   │   ├── dbt.py          # 3–5. job: dbt modellek assetként
│   │   │   ├── search.py       # 6. job: Elasticsearch-indexelés
│   │   │   └── analysis/       # elemzések, előrejelzés
│   │   ├── checks/             # Great Expectations asset checkek
│   │   ├── replay.py           # as-of szeletelés logikája
│   │   ├── sensors.py          # visszajátszó szenzor
│   │   └── jobs.py
│   ├── dbt/                    # dbt projekt
│   │   ├── models/{staging,intermediate,marts}/
│   │   ├── snapshots/          # SCD2 (vevő lakóhelye)
│   │   ├── macros/ tests/ seeds/
│   └── tests/                  # pytest
├── superset/                   # dashboard-exportok + init szkript
├── kibana/                     # mentett objektumok (ndjson)
├── postgres/init/              # adatbázisok, sémák, kiterjesztések
├── notebooks/kovetkeztetesek.ipynb
├── docs/                       # specifikáció, végső dokumentáció
├── data/                       # (gitignore) Kaggle-zip, API-pillanatképek
└── tests/test_api_smoke.py     # már megvan
```

**Miért így:** a Python-kód, a dbt projekt és a Dockerfile egy helyen van, mert a Dagster-konténer mindhármat használja. A dashboardok és Kibana-nézetek fájlként kerülnek a repóba, így indításkor automatikusan betölthetők, nem kell kézzel kattintgatni.

---

## 2. Futtatási környezet (Docker Compose)

### 2.1 Szolgáltatások

| Szolgáltatás | Image | Feladat | Memória (becslés) |
|---|---|---|---|
| `postgres` | `postgis/postgis` (rögzített verzió) | adattárház (`dwh`), Dagster- és Superset-metaadat külön adatbázisban | ~0,5 GB |
| `dagster-webserver` | saját (`pipeline/Dockerfile`) | Dagster felület (`:3000`) | ~0,5 GB |
| `dagster-daemon` | saját | ütemezések, szenzorok, futások | ~0,7 GB |
| `elasticsearch` | elastic hivatalos, single-node | szövegindex | ~1,5 GB (1 GB heap) |
| `kibana` | elastic hivatalos | szövegelemző dashboard (`:5601`) | ~0,7 GB |
| `superset` | apache/superset (rögzített verzió) | üzleti dashboardok (`:8088`) | ~1 GB |
| `superset-init` | ugyanaz | egyszer fut: admin, adatkapcsolat, dashboard-import | – |

Összesen kb. 5–6 GB. A WSL2 alapból a 14 GB RAM felét kapja, ez szűken elég.

### 2.2 Döntések és indoklás

- **A Dagster kódja ugyanabban az image-ben fut, mint a webserver és a daemon.** Kisebb a memóriaigény, és nincs külön kód-szerver konténer. Egy egygépes demóhoz ez elég.
- **Egy Postgres-példány, három adatbázis** (`dwh`, `dagster`, `superset`): kevesebb konténer, de az adatok logikailag elkülönülnek. Az `init` SQL létrehozza őket, a `postgis` és `unaccent` kiterjesztéseket, valamint a sémákat (`source`, `raw`, `staging`, `intermediate`, `mart`, `quarantine`, `analysis`, `dq`).
- **Healthcheckek és `depends_on: condition: service_healthy`:** a Dagster csak akkor indul, ha a Postgres és az Elasticsearch már fogad kapcsolatot.
- **Elasticsearch biztonság kikapcsolva** (`xpack.security.enabled=false`): helyi demó, nem kerül ki internetre. A dokumentációban jelezzük, hogy élesben ez nem így lenne.
- **Rögzített image-verziók** (soha nem `latest`): így a rendszer egy év múlva is ugyanúgy indul.
- **Jupyter nem kerül konténerbe:** helyben, `uv run jupyter lab` paranccsal fut, így nem foglal memóriát a stack mellett.
- **Windows-buktatók:**
  - `.gitattributes`-szel LF sorvég a konténerben futó szkripteknek, mert a CRLF elrontja őket;
  - az Elasticsearch-hez `vm.max_map_count=262144` kell a WSL2-ben. Erre egy `scripts/wsl-setup.ps1` és egy README-szakasz készül.

### 2.3 Python-környezet (uv)

- `pipeline/pyproject.toml` + `uv.lock` a repóban. **Python 3.13**, mert a tárgy szerint a `dagster-dbt` a 3.14-et még nem támogatja.
- A Dockerfile `uv sync --frozen` paranccsal telepít, így a konténerben pontosan a lock-fájl szerinti verziók vannak.
- Fő csomagok: `dagster`, `dagster-webserver`, `dagster-postgres`, `dagster-dbt`, `dbt-postgres`, `dlt[postgres]`, `great_expectations`, `pandas`, `sqlalchemy`, `psycopg`, `elasticsearch`, `statsmodels`, `scikit-learn`, `rapidfuzz`, `unidecode`, `pytest`. A pontos verziókat a megvalósítás elején rögzítjük, ellenőrizve, hogy kompatibilisek egymással.

---

## 3. Adatforrások és betöltés

### 3.1 Az Olist adat sajátosságai, amelyekre építünk

| Fájl | Kulcs | Megjegyzés |
|---|---|---|
| `olist_orders_dataset.csv` | `order_id` | státusz + 5 időbélyeg (vásárlás, jóváhagyás, futárnak átadás, kiszállítás, ígért dátum) |
| `olist_order_items_dataset.csv` | `order_id` + `order_item_id` | ár, szállítási díj, eladó, termék |
| `olist_order_payments_dataset.csv` | `order_id` + `payment_sequential` | fizetési mód, részletek |
| `olist_order_reviews_dataset.csv` | `review_id` (**nem egyedi!**) | pontszám 1–5, cím, szöveg, létrehozás dátuma |
| `olist_customers_dataset.csv` | `customer_id` (rendelésenként új!) | a valódi vevő: `customer_unique_id` |
| `olist_sellers_dataset.csv` | `seller_id` | irányítószám-előtag, város, állam |
| `olist_products_dataset.csv` | `product_id` | kategória (portugál), méretek; elgépelt oszlopnevek (`lenght`) |
| `olist_geolocation_dataset.csv` | – | kb. 1 millió sor, irányítószám-előtagonként sok koordináta és városnév-változat |
| `product_category_name_translation.csv` | kategória | portugál → angol |
| `olist_marketing_qualified_leads_dataset.csv` | `mql_id` | első kontaktus, forrás (`origin`), landing page |
| `olist_closed_deals_dataset.csv` | `mql_id` | `seller_id`, üzleti szegmens, megkötés dátuma |

Ismert minőségi problémák, amelyeket kezelni kell (ezekből lesz a „komplex ETL”):
- duplikált `review_id`-k;
- hiányzó kiszállítási dátumok, nem kiszállított rendelések;
- a földrajzi táblában kiugró koordináták (Brazílián kívüli pontok) és ékezetes vagy ékezet nélküli városnevek;
- egyes irányítószám-előtagok hiányoznak a földrajzi táblából;
- 2016 ritka, és 2018 szeptembere után alig van rendelés. **Ezért a visszajátszás 2018-08-31-ig tart, az utána lévő pár nap kiugró adatként kezelendő.**

### 3.2 1. ETL job – Kaggle-forrás és napi szelet

**a) Egyszeri forrás-inicializálás (`olist_source` asset, nem partícionált)**
- A Kaggle zipet bejelentkezés nélkül tölti le (ezt a smoke teszt már igazolta), a `data/` mappába cache-eli, és ellenőrzi a méretét és a fájllistát.
- A 11 CSV-t változatlanul a `source` sémába tölti. Ez játssza egy működő webáruház operatív adatbázisának szerepét.
- **Miért kell a `source` réteg:** a visszajátszáshoz kell egy „igazság”, amiből napról napra szeletelünk. A `raw` réteg így úgy épül fel, mintha az adat valóban naponta érkezne.

**b) Referenciatáblák (`olist_reference` asset)**
- Termékek, eladók, kategória-fordítás, földrajz, marketing-leadek: ezek nem napi események, egyben töltődnek a `raw`-ba.
- Kivétel: a leadek az első kontaktus dátuma, a szerződések a megkötés dátuma szerint szintén napi szeletben érkeznek. Így a marketing-dashboard is „élő”.

**c) Napi esemény-szelet (`olist_daily_events` asset, napi partíció)**
Egy rendelés valójában három, különböző napon történő esemény. A `D` napra futó partíció:
1. **vásárlás:** a `D` napon leadott rendelések, a tételeikkel és fizetéseikkel;
2. **státuszváltás:** azok a rendelések, amelyeknek `D`-n változott valamelyik időbélyege (jóváhagyás, futár, kiszállítás);
3. **értékelés:** a `D`-n létrehozott értékelések.

**„As-of” maszkolás** (`replay.py`): a rendelés sorában a `D` utáni időbélyegek `NULL`-ra állnak, a státusz pedig ezekből számolódik (pl. `D`-n még `shipped`, egy héttel később `delivered`). Ugyanaz a rendelés így több napon is megérkezik, egyre frissebb állapotban.
- Írásmód: dlt `merge` a kulcs szerint. Ugyanaz a nap kétszer futtatva ugyanazt az állapotot adja (**idempotens**).
- Minden sor kap egy `_loaded_at` és egy `_replay_day` oszlopot. A dbt inkrementális modelljei ezek alapján dolgoznak (ld. 4.4).

**Miért ilyen részletes a szimuláció:** így valódi késve érkező adat keletkezik. Ez a tárgy eseményfeldolgozási anyagának (watermark, késve érkező adat, idempotencia) gyakorlati megvalósítása, és ez különbözteti meg a rendszert az óra demóitól.

### 3.3 2. ETL job – API-betöltés (dlt)

| Forrás | dlt resource | Növekményesség | Ütemezés | Kulcs |
|---|---|---|---|---|
| BCB SGS 1 (USD/BRL) | `bcb_usd_brl` | `incremental("data")` | naponta | dátum |
| BCB SGS 433 (IPCA) | `bcb_ipca` | `incremental("data")` | havonta | hónap |
| IBGE SIDRA 6579 (népesség, állam + település) | `ibge_population` | évenként | évente / induláskor | év + IBGE-kód |
| IBGE SIDRA 5938 (GDP, állam) | `ibge_gdp` | évenként | évente / induláskor | év + állam |
| Nager.Date | `holidays_br` | évenként | évente / induláskor | dátum + név |

- **Visszajátszás alatt** az API-k a szimulált nap szerinti időszakot kérik le (pl. az árfolyamot `D`-ig). Így a rendszer „nem lát a jövőbe”.
- **Hibatűrés:** Dagster `RetryPolicy` (3 próba, exponenciális várakozás). Ha végleg elbukik, a ráépülő modellek az utolsó ismert értékkel dolgoznak, és a sor `is_imputed` jelzőt kap (ld. 4.3).
- **Offline mód:** minden API-válasz időbélyeggel mentődik a `data/api_snapshots/` mappába. `OFFLINE=1` beállításnál a rendszer innen tölt, így a bemutató internet nélkül is megy.
- **Népességi törés:** az IBGE 2018-ban módszertant váltott (pl. Rondônia 1,81 M → 1,76 M). Ezt a dbt-ben jelezzük (`methodology_break` jelző), és az arányosításnál a dokumentációban megemlítjük.
- **Miért dlt:** a tárgy ezt tanítja API-betöltésre. Az incremental állapotot és a sémát magától kezeli, és a `merge` írásmód miatt az ismételt futás nem duplikál.

### 3.4 Első minőségi kapu: Great Expectations a beérkező adagon

Asset checkként (`blocking=True`) fut minden napi partíció és API-betöltés után. Ha elbukik, a dbt lépések nem indulnak el.

| Ellenőrzés | Példa |
|---|---|
| Séma | elvárt oszlopok megvannak, típusok jók |
| Kulcsok | `order_id` nem üres, (`order_id`, `order_item_id`) egyedi az adagban |
| Tartomány | `review_score` ∈ {1..5}, `price` > 0, koordináta Brazília befoglaló téglalapjában |
| Sorrend | `order_approved_at` ≥ `order_purchase_timestamp` |
| **Múltból számolt elvárás** | a napi rendelésszám a korábbi azonos hétköznapok átlaga ± 4 szórás tartományban (a tárgy 419. diájának elve) |
| API | árfolyam 1,5–8 BRL/USD között; 27 állam megvan |

- Minden validáció eredménye a `dq.validation_results` táblába is kiíródik. Erre épül az adatminőség-dashboard.
- **Miért kell a dbt tesztek mellé:** a hibás adag így meg sem jut a transzformációig, és a GX gazdagabb (eloszlás-alapú) elvárásokat is tud.

---

## 4. Transzformáció (dbt)

### 4.1 Rétegek és materializáció

| Réteg | Séma | Materializáció | Tartalom |
|---|---|---|---|
| staging | `staging` | view | 1:1 a raw táblákkal: átnevezés, típusok, tisztítás, érvényességi jelzők |
| intermediate | `intermediate` | table / incremental | összekapcsolás, dúsítás, entitásfeloldás |
| marts | `mart` | incremental (`unique_key`) | csillagséma + KPI-táblák |
| hibás sorok | `quarantine` | table | ami nem ment át az érvényességi szabályokon |

### 4.2 3. ETL job – Tisztítás (`staging`)

- **Típusok:** szöveges időbélyegek → `timestamp`, összegek → `numeric(12,2)`.
- **Duplikált értékelések:** `review_id`-nként a legutolsó `review_answer_timestamp` marad (`row_number()`). A többi a karanténba kerül, okkal együtt.
- **Hiányzó dátumok:** a nem kiszállított rendelések `is_delivered = false` jelzőt kapnak. Késés ezekre nem számolódik, de a lemondási arányban szerepelnek.
- **Kategóriák:** join a fordítótáblával. A hiányzó kategória `unknown` lesz, nem tűnik el a sor.
- **Elgépelt oszlopnevek** (`product_name_lenght`) javítása.
- **Érvényességi szabályok** soronként (`is_valid` + `invalid_reason`). Az érvénytelen sor a `quarantine.*` táblákba kerül, nem a martokba. Ez a „hibás sorok elkülönítése” a specifikációból.

### 4.3 4. ETL job – Dúsítás (`intermediate`)

**a) Entitásfeloldás: városnevek** (`int_city_resolved`)

Probléma: ugyanaz a város többféle alakban szerepel („sao paulo”, „são paulo”, „s. paulo”, „sp”), és egy irányítószám-előtaghoz több név is tartozik.

1. **Normalizálás:** kisbetű, ékezetek eltávolítása (`unaccent`), írásjelek és felesleges szóközök törlése.
2. **Blocking:** csak azonos államon belül keresünk párt (a tárgy 558. diája). Ez nagyságrendekkel csökkenti az összehasonlításokat.
3. **Hasonlóság:** Python-assetben `rapidfuzz` (Jaro–Winkler és token-alapú arány), a **SIDRA hivatalos településlistájához** (5570 település, IBGE-kóddal) illesztve. Ezt az API-t már ellenőriztük.
4. **Döntés:** ha a pontszám ≥ 0,92, automatikus az illesztés. A 0,85–0,92 közötti esetek egy kézzel ellenőrizhető `seeds/city_overrides.csv` fájlba kerülnek. Az alatta lévők `unresolved` jelölést kapnak.
5. **Golden record:** irányítószám-előtagonként egy hivatalos település (IBGE-kód, név, állam) és egy medián koordináta. A kiugró pontokat előtte kiszűrjük (Brazília befoglaló téglalapja és az állam szerinti medián távolság).

Eredmény: egységes `dim_geography`, településszintű népességgel. Ez teszi lehetővé a lefúrást (állam → város) és a „rendelés / 1000 lakos” mutatót városszinten is.

**b) Térbeli dúsítás (PostGIS)**
- `geography(Point, 4326)` a vevő és az eladó irányítószám-előtagjának golden koordinátájából.
- `ST_Distance` → `distance_km` minden rendeléstételre.
- **Miért PostGIS és nem Python haversine:** az adattárházban marad a számítás (ELT elv), indexelhető, és a tárgy „Hol?” fejezete pontosan ezt tanítja.

**c) Időbeli és pénzügyi dúsítás**
- **Napi naptár** (`dbt_utils.date_spine`, 2016–2018): hétvége, brazil munkaszüneti nap, **Black Friday** (november negyedik péntekje, a Nager nem tartalmazza, ezért számoljuk), karácsonyi szezon.
- **Árfolyam:** hétvégén és ünnepnapon nincs árfolyam, ott az előző érvényes érték kerül be (`is_imputed = true`). Ugyanez a logika érvényes, ha az API kiesik.
- **Inflációval korrigált (reál) érték:** IPCA-láncindexszel 2018. augusztusi árakra átszámolva. Így a 2017-es és 2018-as bevétel összehasonlítható.
- **Szállítási mutatók:** `delivery_days` (kiszállítás − vásárlás), `delay_days` (kiszállítás − ígért dátum), `is_late`, `freight_ratio` (szállítási díj / ár).
- **Állami és települési demográfia** az adott évre (népesség, egy főre jutó GDP).

### 4.4 5. ETL job – Csillagséma és KPI-k (`mart`)

**Ténytáblák**

| Tábla | Granularitás | Fő mértékek |
|---|---|---|
| `fact_order` | egy rendelés | státusz, időbélyegek, `delivery_days`, `delay_days`, `is_late`, végösszeg (BRL, USD, reál), fizetési mód, részletek száma, értékelés pontszáma |
| `fact_order_item` | egy rendeléstétel | ár, szállítási díj (BRL/USD/reál), `distance_km`, `freight_ratio` |
| `fact_review` | egy értékelés | pontszám, van-e szöveg, válaszidő, kapcsolódó rendelés késése |
| `fact_seller_lead` | egy marketing-lead | forrás, landing page, megkötve-e, napok a megkötésig, szegmens, az eladó későbbi bevétele (90/180 nap) |

**Dimenziók**

| Tábla | Megjegyzés |
|---|---|
| `dim_date` | naptár, ünnepek, Black Friday, árfolyam, infláció |
| `dim_customer` | `customer_unique_id` szinten. **SCD2** dbt snapshottal: ha a vevő lakóhelye rendelések között változik, a régi rendelés a régi városhoz tartozik. A tárgy 176–177. diáján szereplő technika. |
| `dim_seller` | golden city, állam |
| `dim_product` | kategória (portugál, angol), méretek, súlykategória |
| `dim_geography` | település (IBGE-kód) → állam → régió hierarchia, népesség, GDP; ez adja a lefúrási utat |

- **Surrogate key-k** (`dbt_utils.generate_surrogate_key`), a dimenziók `-1` kulcsú „ismeretlen” sorral. Így egy hiányzó dimenzióérték nem ejti ki a tényt a riportból.
- **Inkrementalitás és késve érkező adat:** a martok a betöltés ideje (`_loaded_at`) szerint inkrementálisak, nem az esemény ideje szerint. Így a három héttel később beérkező értékelés vagy kiszállítás is frissíti a régi rendelést (`unique_key` szerinti `merge`). **Miért nem eseményidő szerint:** a tárgy dbt-diája (415.) fix 7 napos visszanyúlást használ, de nálunk a késés akár 30+ nap is lehet. A betöltési idő szerinti szűrés ezt határ nélkül, olcsón kezeli.

**KPI- és elemzési táblák**
- `mart_kpi_daily`: bevétel, rendelésszám, átlagos kosár, késési arány, átlagos értékelés, lemondási arány naponta.
- `mart_rfm`: Recency, Frequency, Monetary vevőnként, kvintilis pontokkal és szegmenscímkével.
- `mart_state_potential`: rendelés és bevétel 1000 lakosra, illetve az egy főre jutó GDP-hez viszonyítva, államonként és évente.
- `mart_delivery_satisfaction`: késési sávok (diszkretizálás: korán / időben / 1–3 / 4–7 / 8+ nap késés) × átlagos pontszám.
- `mart_funnel`: lead → szerződés konverzió forrásonként és szegmensenként.

### 4.5 Második minőségi kapu: dbt tesztek

- **Beépített:** `unique` és `not_null` a kulcsokon, `relationships` (tény → dimenzió), `accepted_values` (státusz, pontszám).
- **Saját SQL-tesztek:** a `delivery_days` nem negatív; a rendelés végösszege megegyezik a tételek és a szállítás összegével (±0,01); egyetlen napon sem esik 0-ra a rendelésszám a visszajátszott időszakban.
- **Súlyosság:** `warn_if: ">0"`, `error_if: ">1%"` jellegű küszöbök. A kis hibák csak figyelmeztetnek, a nagyok megállítják a láncot.
- **`store_failures: true`:** a hibás sorok a `quarantine` sémába kerülnek, az adatminőség-dashboard innen számol.
- **Dagster-integráció:** a dbt tesztek asset checkként jelennek meg. Ha egy blokkoló teszt elbukik, a ráépülő assetek (Elasticsearch, elemzések) nem frissülnek, és **a dashboard a legutóbbi jó állapotot mutatja.**

---

## 5. Orchestráció (Dagster)

### 5.1 Partíciók

- `DailyPartitionsDefinition(start_date="2016-09-01", end_date="2018-09-01")`.
- A partícionált assetek: a napi Kaggle-szelet és a dbt modellek. A dbt a partíció napját változóként kapja (`--vars '{"replay_day": ...}'`), így a dátumfüggő szűrők (pl. `mart_kpi_daily`) tudják, meddig tart a „jelen”.

### 5.2 Jobok (futtatható egységek a Dagsterben)

| Dagster job | Tartalom | Indítás |
|---|---|---|
| `init_job` | forrás-inicializálás, referenciatáblák, API-k a teljes időszakra, település-golden record | egyszer, induláskor (szenzor ellenőrzi, megtörtént-e) |
| `daily_job` | napi szelet → GX → dbt build → Elasticsearch | visszajátszó szenzor, napi partícióra |
| `api_job` | API-k frissítése | napi ütemezés (élő módban), visszajátszáskor a `daily_job` része |
| `analysis_job` | elemzések, előrejelzés | minden 30. visszajátszott nap után, illetve kézzel |

### 5.3 Visszajátszás

- **Kezdőállapot:** induláskor egyetlen futás tölti be a 2016-09-01 és 2016-12-31 közötti partíciókat (Dagster `BackfillPolicy.single_run()`). Így a dashboardokon kezdettől van adat.
- **Visszajátszó szenzor** (`minimum_interval_seconds = REPLAY_INTERVAL_SECONDS`, alapból 60): megkeresi a legutolsó sikeresen feldolgozott napot, és a következőre indít futást. Ha az előző futás még tart vagy elbukott, nem lép tovább. Így nem torlódnak fel a futások, és a napok sorrendje sem borul.
- **Konkurencia:** a `daily_job`-ból egyszerre egy futhat (`tag_concurrency_limits`). Erre a sorrendhelyes inkrementális betöltés miatt van szükség.
- **Fontos számítás:** 2017-01-01 és 2018-08-31 között 608 nap van, ez percenként egy nappal **kb. 10 óra**. Ezért:
  - a sebesség állítható (`REPLAY_INTERVAL_SECONDS`, pl. 5 mp → 50 perc);
  - a kezdőnap is állítható (`REPLAY_START`). A bemutatóhoz egy előre feltöltött állapotból indulunk (pl. 2018-06-ig), és élőben csak az utolsó hetek mennek le percenként, látványos eseményekkel (pl. egy ünnepnapi csúcs).
- **Backfill tetszőleges időszakra:** a Dagster felületén bármely napi partíció újrafuttatható. Az idempotencia miatt ez biztonságos.

### 5.4 Hibakezelés összefoglalva

| Hiba | Kezelés |
|---|---|
| átmeneti API-hiba | `RetryPolicy` (3×, exponenciális várakozás) |
| végleges API-hiba | utolsó ismert érték, `is_imputed` jelzővel, figyelmeztetés a dashboardon |
| hibás adag (GX) | blokkoló check: a nap nem megy tovább, a szenzor nem lép |
| kevés hibás sor (dbt) | figyelmeztetés + karantén, a lánc fut tovább |
| sok hibás sor (dbt) | blokkoló hiba: a ráépülő assetek nem frissülnek |
| ugyanaz a nap kétszer | `merge` / `unique_key`: azonos végállapot |

### 5.5 Megfigyelhetőség

- Dagster felület: lineage-gráf, futások, asset checkek, partíció-állapottérkép (melyik nap ment le).
- `dq` séma: validációs eredmények, karantén-számok, utolsó feldolgozott nap. Ezt mutatja a Superset adatminőség-dashboardja.
- (Opcionális, ha marad idő: Grafana a pipeline élő felügyeletére és riasztásra.)

---

## 6. Szövegindexelés és szövegelemzés (6. ETL job)

- **Index:** `reviews`, explicit mappinggel. A `comment_title` és `comment_message` mezők a beépített `portuguese` elemzőt használják (stemming, stopszavak), mellettük egy `keyword` almező. Mellé kerülnek a szűréshez szükséges mezők: pontszám, dátum, állam, kategória, késés, eladó.
- **Betöltés:** Python asset, `helpers.bulk`, a dokumentum-azonosító a `review_id`. Csak a `D` napon új vagy változott értékelések mennek be (a mart `_loaded_at` alapján). Újrafuttatáskor felülír, nem duplikál.
- **Kibana:**
  - Discover mentett kereséssel („negatív értékelések”);
  - Lens-vizualizációk: kifejezésfelhő az 1–2 pontos értékelésekről, gyakori kifejezések időben, pontszámeloszlás késés szerint;
  - **`significant_text` aggregáció:** mely szavak jellemzőek a negatív értékelésekre a pozitívakhoz képest (pl. „não recebi” – nem kaptam meg). Ez kvantitatív, nem csak szófelhő.
- **Export:** a Kibana-objektumok `ndjson`-ban a repóban vannak, induláskor a Saved Objects API-val töltődnek be.
- **Miért Elasticsearch, és nem Postgres full-text:** a portugál elemző, a `significant_text` és a Kibana felfedező felülete együtt sokkal erősebb, és a tárgy NoSQL-anyagát is lefedi. A Postgres full-textje tartalék megoldás lehet.

---

## 7. Elemzések és következtetések (Python)

Minden elemzés Dagster asset (`analysis_job`): a `mart` táblákból olvas, és az `analysis` sémába ír táblát. Erre épül a Superset és a notebook. **Miért nem a notebookban számolunk:** így az eredmény újrafuttatható, a lineage-gráfon látszik, és a dashboard mindig a friss számot mutatja. A notebook csak megjelenít és magyaráz.

| # | Kérdés | Módszer | Kimenet |
|---|---|---|---|
| 1 | Mennyire rontja a késés és a távolság az értékelést? | Mann–Whitney-teszt (késett vs. időben), ordinális logisztikus regresszió (`statsmodels` `OrderedModel`): pontszám ~ késés + távolság + szállítási díj aránya + kategória + állam; hatásméret | `analysis.delay_effect`, szöveges összefoglaló |
| 2 | Hol van kiaknázatlan piac? | log-log regresszió az államokra: rendelés/fő ~ egy főre jutó GDP; a negatív maradékú államok a „vártnál kevesebbet vásárolnak” | `analysis.state_potential` |
| 3 | Milyen vásárlói szegmensek vannak? | RFM-pontok + KMeans (szabványosítás, k a sziluett-érték alapján); visszatérő vásárlók aránya | `analysis.customer_segments` |
| 4 | Hogyan alakul a heti bevétel? | alapmodellek: szezonális naiv és 4 hetes mozgóátlag; modell: Ridge-regresszió késleltetett értékekkel, hét-az-évben és ünnep/Black Friday jelzővel. **Gördülő kiértékelés** időrendben (mindig csak a múltból tanul), MAE és torzítás | `analysis.forecast`, `analysis.forecast_eval` |
| 5 | Mely marketingcsatornák hozzák a legjobb eladókat? | konverzió forrásonként (khi-négyzet próba), az eladók 180 napos bevétele forrásonként (Kruskal–Wallis), átfutási idő a megkötésig | `analysis.channel_performance` |
| 6 | Mire panaszkodnak a vevők? | Elasticsearch `significant_text`, a késéssel összevetve | `analysis.complaint_terms` |

**Előre látható eredmények és őszinte korlátok** (ezeket a dokumentációban is jelezzük):
- Az Olistban a vevők kb. 97%-a csak egyszer vásárol. Az RFM-ben a gyakoriság ezért alig differenciál. Ez maga is fontos üzleti következtetés: a megtartás a gyenge pont.
- Az előrejelzéshez kb. 85 hét adat van, és csak egy teljes értékű Black Friday (2017). A modell várhatóan csak szerényen veri az alapmodellt. Ezt számszerűen kimutatjuk, nem szépítjük.
- A regresszió összefüggést mutat, nem okozatiságot. A késés hatása viszont dózisfüggő (minél nagyobb a késés, annál rosszabb a pontszám), ami erősíti az értelmezést.

**Notebook** (`notebooks/kovetkeztetesek.ipynb`): a hat kérdés egymás után, mindegyiknél a kérdés, egy ábra, a szám és egy-két mondatos következtetés. Az `analysis` sémából olvas, nem számol újra.

---

## 8. Vizualizáció (Superset)

### 8.1 Beállítás

- `superset-init` konténer: adatbázis-migráció, admin felhasználó (`.env`-ből), `dwh` kapcsolat, majd a repóban lévő dashboard-export ZIP importja (`superset import-dashboards`). **Így egy friss gépen is kattintás nélkül megjelenik minden.**
- Datasetek: a `mart` és `analysis` táblák, mentett mértékekkel (pl. `késési arány = avg(is_late::int)`). Ez a Superset könnyű szemantikai rétege.
- **Lefúrás:** a Superset „Drill by” és „Drill to detail” funkciója a `dim_geography` hierarchián: régió → állam → település → eladó. Emellett keresztszűrés a diagramok között és natív szűrők (dátumtartomány, állam, kategória, fizetési mód).
- **Térkép:** a Superset Country Map vizualizációja Brazíliát is támogatja, államszinten. Településszinten deck.gl pontok kerülnek a golden koordinátákra.
- Automatikus frissítés: a dashboardok 1 percenként frissülnek, így a visszajátszás élőben látszik.

### 8.2 Dashboardok

| Dashboard | Tartalom | Melyik kérdésre felel |
|---|---|---|
| **Értékesítés** | KPI-számok (bevétel, rendelés, kosárérték, USD és reál érték), bevétel időben ünnepjelöléssel, kategóriák, Brazília-térkép, lefúrás államtól eladóig | áttekintés |
| **Logisztika és elégedettség** | késési sávok × pontszám, távolság és késés szórásdiagramja, államonkénti késési térkép, a regresszió eredménye | 1. |
| **Piac és előrejelzés** | rendelés/1000 lakos térképen, a GDP-hez viszonyított potenciál, heti előrejelzés az alapmodellekkel és a tényadattal | 2., 4. |
| **Vásárlók és marketing** | RFM-szegmensek, visszatérő vásárlók aránya, lead-tölcsér, csatornák teljesítménye | 3., 5. |
| **Adatminőség** | karanténba került sorok naponta és okonként, GX-eredmények, utolsó feldolgozott nap, pótolt (imputált) értékek aránya | üzemeltetés |

A szövegelemzés (6. kérdés) Kibanában van. A Superset logisztikai dashboardja egy linkkel mutat rá.

---

## 9. Tesztelés

A tárgy négy ETL-teszttípusa (131–135. dia) szerint:

| Típus | Mit | Hogyan |
|---|---|---|
| **Egységteszt** | tiszta függvények: as-of maszkolás, városnév-normalizálás, hétvégi árfolyam-pótlás, Black Friday-számítás | `pytest`, kis kézzel írt bemenetekkel |
| **Integrációs teszt** | egy rövid időszak (pl. 3 nap) végigfuttatása egy tesztadatbázison; az idempotencia ellenőrzése (ugyanazt a napot kétszer futtatva azonos sorszámok és ellenőrzőösszegek) | `pytest` + Dagster `materialize()` egy teszt-sémán |
| **Rendszerteszt** | `docker compose up` után minden szolgáltatás egészséges, a Superset és a Kibana válaszol, a dashboardok importálódtak | szkript (`scripts/system_check.py`) |
| **Regressziós teszt** | egy rögzített időszak KPI-jai (bevétel, rendelésszám, átlagos pontszám) egyeznek az elmentett értékekkel | `pytest`, „golden” CSV-vel összevetve |
| **Teljesítményteszt** | egy napi partíció 60 mp-nél gyorsabban fut (különben a percenkénti visszajátszás feltorlódik) | a Dagster futásidő-metaadataiból, teszt + dashboard |
| **Adatminőség** | GX a beérkező adagon, dbt tesztek a martokon | lásd 3.4 és 4.5 |
| **API smoke** | a források elérhetők, és a teljes időszakra adnak adatot | `tests/test_api_smoke.py` (kész) |

---

## 10. Megvalósítási sorrend

Minden mérföldkő végén működő, kipróbálható állapot van. Így ha kifutunk az időből, egy kisebb, de teljes rendszer áll.

| # | Mérföldkő | Eredmény |
|---|---|---|
| 1 | **Váz:** repó-szerkezet, uv-projekt, Compose (Postgres + Dagster), `.env`, `.gitattributes` | `docker compose up` → üres Dagster-felület |
| 2 | **Betöltés (teljes, visszajátszás nélkül):** Kaggle → `source` és `raw`, API-k dlt-vel | minden nyers adat bent van |
| 3 | **dbt alap:** staging → intermediate → mart a teljes adaton, tesztekkel | csillagséma kész, lekérdezhető |
| 4 | **Superset:** kapcsolat, datasetek, 2 dashboard, export/import | első látható eredmény |
| 5 | **Visszajátszás:** partíciók, as-of szeletelés, inkrementális modellek, szenzor, idempotencia-teszt | „élő” rendszer |
| 6 | **Adatminőség:** GX-checkek, karantén, `dq` séma, adatminőség-dashboard | hibakezelés bemutatható |
| 7 | **Entitásfeloldás + PostGIS + SCD2** | komplex ETL rész kész |
| 8 | **Elasticsearch + Kibana** | szövegelemzés |
| 9 | **Elemzések + notebook + maradék dashboardok** | következtetések |
| 10 | **Csiszolás:** tesztek, README, bemutató-forgatókönyv, offline mód, rendszerteszt | átadható |
| 11 | **Dokumentáció** (max. 5 oldal) és bemutató (élő vagy videó) | beadás |
| + | Opcionális: Grafana felügyelet és riasztás | ha marad idő |

**Miért ez a sorrend:** előbb a teljes adat statikusan (2–4.), mert így a modellek és a dashboardok gyorsan fejleszthetők és ellenőrizhetők. A visszajátszás (5.) csak ezután jön, mert az a meglévő modelleket teszi inkrementálissá. Fordítva minden hibát egy lassan futó, napi léptetésű rendszerben kellene keresni.

---

## 11. Kockázatok

| Kockázat | Hatás | Kezelés |
|---|---|---|
| Kevés RAM (14 GB, a Docker kb. 7 GB-ot kap) | lassú vagy összeomló konténerek | memóriakorlátok konténerenként, ES heap 1 GB, `.wslconfig`-ben a WSL memóriájának emelése (pl. 9 GB) |
| Csomagverzió-ütközés (Dagster, dbt, GX, Python 3.13) | telepítés nem megy | az 1. mérföldkőben rögzítjük és lock-fájlba tesszük a működő kombinációt |
| Elasticsearch a WSL2-ben (`vm.max_map_count`) | ES nem indul | beállító szkript + README |
| Superset export/import verziófüggő | dashboardok nem töltődnek be | rögzített Superset-verzió, az exportot ugyanazzal a verzióval készítjük |
| API-kiesés a bemutatón | hiányzó adat | offline pillanatképek (`OFFLINE=1`) |
| Az entitásfeloldás pontatlan | rossz városszintű számok | küszöbök + kézi `city_overrides.csv` + egyezési arány a dokumentációban |
| A teljes visszajátszás kb. 10 óra | nem fér bele a bemutatóba | állítható sebesség és kezdőnap, előre feltöltött állapot |
| Időhiány | nem készül el minden | a mérföldkövek sorrendje miatt mindig van működő részrendszer; a 7–9. pontok szűkíthetők |

---

## 12. Eltérések a megvalósításban

A megvalósítás során az alábbi pontokon tértünk el a fenti tervtől. A specifikáció tartalmát egyik sem érinti.

| Terv | Megvalósítás | Miért |
|---|---|---|
| Kezdőállapot: 2016-09-01-től egy tartományos futás (`BackfillPolicy.single_run()`) | Egyetlen partíció futása (`bootstrap_job`, `mercado/load_from` címkével), amely a partíció napjáig a teljes előzményt as-of állapotban tölti be | A Dagster tartományfutásnál partíciónként és assetenként külön eseményt naplóz (~40 ezer), ez fél óránál tovább tartott volna. Következmény: a partíciótérképen csak a kezdőnap és az utána visszajátszott napok látszanak feldolgozottnak. A `single_run` backfill a felületről továbbra is indítható. |
| A dbt minden nap a teljes projektet építi | `bootstrap_job`: teljes projekt; `daily_job`: csak a napi szeletekre épülő modellek és tesztjeik (38 asset az 53-ból) | A referencia-modellek (földrajz, golden irányítószám, termék, eladó) naponta nem változnak; így fér bele egy nap a percenkénti ütembe. |
| A partíció napja dbt-változó (`--vars replay_day`) | A „mai napot” a napi betöltés a `raw.replay_state` táblába írja, a modellek onnan olvassák | A futásonként változó `--vars` minden nap teljes újraelemzést váltana ki a dbt-ben (+10 mp). |
| `dim_customer` SCD2 dbt snapshottal | SCD2 a rendeléstörténetből levezetve (`int_customer_versions`, „szigetek” módszere) | A snapshot csak a futáskori állapotot látja: a tömeges kezdőbetöltés elrejtené a köztes lakóhelyeket. A levezetett változat determinisztikus és újrafuttatható. |
| Python-assetek egy-egy assetként (`olist_daily_events`, `api_reference`, ...) | Minden raw tábla saját asset (`raw/orders`, `raw/fx_usd_brl`, ...), multi-assetként előállítva | A dbt-források így ugyanazt a kulcsot kapják, a lineage-gráf táblaszinten ér össze. |
| GX asset check a betöltés után | A GX-kapu a raw rétegbe írás **előtt** fut az adagon | A hibás adag így be sem kerül a raw rétegbe. A múltból számolt rendelésszám-elvárás csak figyelmeztet (a Black Friday jogosan kiugró). |
| Superset: dashboard-export ZIP importja | A dashboardok kódból jönnek létre a REST API-n (`superset/bootstrap_dashboards.py`) | Olvasható, verziózható, újrafuttatható; nem függ az export formátumától. |
| Kibana: Lens-vizualizációk | Aggregáció-alapú vizualizációk (`kibana/build_objects.py` állítja elő az ndjson-t) | Kódból megbízhatóan előállítható. |
| Településszintű deck.gl térkép | Csak államszintű Country Map; a településszint a lefúró táblában érhető el | A deck.gl alaptérképhez Mapbox-kulcs kellene. |
| `fact_review` kulcsa `review_id` | Kulcs: `order_id` (rendelésenként egy érvényes értékelés), az Elasticsearch-dokumentum azonosítója is ez | Ha egy rendelés értékelését újabb váltja fel, a régi sor/dokumentum így felülíródik (integrációs teszt találta meg). |
| `analysis_job` minden 30. nap után | A kezdőállapot után, minden hónap utolsó napja után és a visszajátszás végén | Naptárhoz igazodó, egyszerűbben követhető. |
| Golden record: állam szerinti medián távolság szűrése | Kétlépéses medián: az előtag első mediánjától 0,5 foknál távolabbi pontok kiesnek | Egyszerűbb, és előtagonként pontosabb. |
| `psycopg` (3) | `psycopg2-binary` | A dlt és a dbt-postgres is ezt használja. |
| Szövegelemzés: kifejezésfelhő és `significant_text` szavakon | 2–3 szavas kifejezések (`review_text.py`), `significant_terms`; magyar fordítás DeepL-lel (`scripts/translate_phrases.py`) | Egy szó a tagadás nélkül az ellenkezőjét sugallja („não foi entregue” → „entregue”); a kifejezés megőrzi a jelentést, és géppel jól fordítható. |
