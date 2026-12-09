# Mercado Lens – dokumentáció

**Üzleti intelligencia nagyházi – Széll Dávid**
Brazil e-kereskedelmi piactér (Olist) elemzése: szállítási teljesítmény, vásárlói elégedettség, regionális értékesítés.
**Bemutató videó:** [a felvétel megtekintése (BME SharePoint)](https://bmeedu-my.sharepoint.com/:v:/r/personal/david_szell_edu_bme_hu/_layouts/15/stream.aspx?id=%2Fpersonal%2Fdavid_szell_edu_bme_hu%2FDocuments%2FFelv%C3%A9telek%2F%C3%89rtekezlet%20vele%20Sz%C3%A9ll%20D%C3%A1vid-20261209_195007-%C3%89rtekezletr%C5%91l%20k%C3%A9sz%C3%BClt%20felv%C3%A9tel.mp4&nav=eyJyZWZlcnJhbEluZm8iOnsicmVmZXJyYWxBcHAiOiJTdHJlYW1XZWJBcHAiLCJyZWZlcnJhbFZpZXciOiJTaGFyZURpYWxvZy1MaW5rIiwicmVmZXJyYWxBcHBQbGF0Zm9ybSI6IldlYiIsInJlZmVycmFsTW9kZSI6InZpZXcifX0%3D&share=cQpBWImMC4CVQ4ibEN5AKum7EgUDe_f5BFUH_S_QQbZzkqmx0w)  
**Forráskód:** [github.com/szelld/bi_hw](https://github.com/szelld/bi_hw)

## 1. Cél és eredmény röviden

A rendszer egy online piactér rendelési adatait négy külső forrással kapcsolja össze, és hat üzleti kérdésre ad
számszerű választ. A három legfontosabb következtetés:

1. **Az elégedettséget a késés rontja, nem a távolság.** Az időben érkező rendelések átlagpontszáma 4,29,
   a késetteké 2,26; 8 napnál nagyobb késésnél az értékelések 80%-a 1–2 pontos. A szöveges panaszok is a meg
   nem érkezett csomagról szólnak.
2. **A megtartás a piactér gyenge pontja:** a vevők mindössze 3,0%-a vásárol másodszor.
3. **Van kiaknázatlan piac:** a rendelés/fő a GDP/fővel nő, de az északi államok (Amazonas −81%, Roraima −56%,
   Amapá −44%) a fejlettségükhöz képest is jóval kevesebbet rendelnek.

A teljes környezet egy paranccsal indul (`docker compose up -d --build`), kattintás nélkül feláll a
dashboardokkal együtt, és a statikus adatot „élő” rendszerként, naponként játssza vissza. Indítás: `README.md`.

## 2. Adatforrások

| # | Forrás | Típus | Mire használjuk |
|---|---|---|---|
| 1 | Kaggle – Brazilian E-Commerce (Olist) | 9 CSV, ~100 ezer rendelés | rendelések, tételek, fizetések, vevők, eladók, termékek, értékelésszövegek, irányítószám→koordináta |
| 2 | Kaggle – Marketing Funnel (Olist) | 2 CSV | 8000 eladói lead, 842 szerződés; `seller_id`-n kapcsolódik az 1. forráshoz |
| 3 | IBGE SIDRA API | REST/JSON | népesség államonként és 5570 településre, állami GDP |
| 4 | Brazil Központi Bank (BCB SGS) API | REST/JSON | napi USD/BRL árfolyam, havi infláció (IPCA) |
| 5 | Nager.Date API | REST/JSON | brazil munkaszüneti napok |

A végállapotban a csillagséma 99 421 rendelést, 112 649 tételt, 97 414 értékelést és 8000 leadet tartalmaz.
Az Olist-adat 2016 végén hiányos (október 11. és január 4. között gyakorlatilag nincs rendelés), ezért a
valódi idősor 2017 januárjától indul; az előrejelzés és a heti trendek is innen számolnak.

## 3. Architektúra

```
Kaggle zip ──► source (szimulált operatív rendszer)
                  │  napi partíció (as-of szelet)
                  ▼
API-k (dlt) ──► raw ──GX──► staging ──► intermediate ──► mart ──dbt teszt──► Superset
                                                         │                  Python elemzések ──► analysis
                                                         └──► Elasticsearch ──► Kibana
```

| Réteg | Eszköz | Szerep |
|---|---|---|
| Orchestráció | Dagster 1.13 | napi partíciók, szenzor, blokkoló ellenőrzések, a dbt modellek assetként, lineage-gráf |
| Betöltés | dlt, Kaggle | növekményes, kulcs szerinti merge (idempotens) |
| Adattárház | PostgreSQL 16 + PostGIS | `source` → `raw` → `staging` → `intermediate` → `mart`, mellette `quarantine`, `analysis`, `dq` |
| Transzformáció | dbt 1.10 | 40 modell, inkrementális tények, 78 teszt |
| Adatminőség | Great Expectations + dbt tesztek | két kapu: a beérkező adagon és a kész táblákon |
| Szövegkeresés | Elasticsearch 8 + Kibana | portugál elemző, 2–3 szavas kifejezések, `significant_terms`, DeepL-fordítás |
| Elemzés | pandas, statsmodels, scikit-learn, scipy | a pipeline részeként, az `analysis` sémába |
| Vizualizáció | Apache Superset 4.1 | 5 dashboard, 56 diagram |
| Környezet | Docker Compose, uv | rögzített image- és csomagverziók (`uv.lock`) |

**Visszajátszás.** A Kaggle-csomag egy `source` sémába kerül, amely egy működő webáruház operatív adatbázisát
játssza; innen a Dagster **napi partíciónként** veszi ki az aznapi eseményeket. Egy rendelés három, különböző
napon történő esemény (vásárlás, státuszváltás, értékelés), ezért a `D` napi szelet **as-of maszkolt**: a `D`
utáni időbélyegek üresek, a státusz ezekből számolódik. Ugyanaz a rendelés így többször is megérkezik, egyre
frissebb állapotban – ez valódi **késve érkező adat**. A `replay_sensor` mindent vezérel: inicializálás → a
`REPLAY_START` előtti előzmény egy futásban → elemzések → naponként egy partíció, egyszerre csak egy futás.
Az API-kból is csak a szimulált napig ismert értékek töltődnek be („nem lát a jövőbe”).

## 4. ETL folyamat (6 job)

**1. Kaggle-betöltés.** Bejelentkezés nélküli letöltés, cache a `data/` mappában, 11 CSV változatlanul a
`source` sémába. A napi szelet dlt `merge`-dzsel kerül a `raw` rétegbe.

**2. API-betöltés.** dlt-források `incremental` kurzorral és merge-dzsel; minden válasz pillanatképként
mentődik, így `OFFLINE=1` mellett internet nélkül is fut. Átmeneti hibára 3 próba exponenciális várakozással.

**3. Tisztítás (`staging`).** Típuskonverzió, elgépelt oszlopnevek javítása, hiányzó kategória → `unknown`,
a nem kiszállított rendelések jelzőt kapnak. A `review_id` a forrásban nem egyedi: azonosítónként a legutolsó
válasz, rendelésenként a legfrissebb értékelés marad. A hibás sorok okkal együtt a **karanténba** kerülnek
(1133 sor: 788 duplikált és 314 felülírt értékelés, 31 Brazílián kívüli koordináta).

**4. Dúsítás (`intermediate`).**
- *Entitásfeloldás:* az Olist 6457 (állam, városnév) változatát illesztjük az IBGE hivatalos településlistájához:
  normalizálás → blocking állam szerint → rapidfuzz hasonlóság (Jaro–Winkler és token-arány) → 0,92 fölött
  automatikus illesztés, 0,85–0,92 között kézi ellenőrzés (13 felülírás; ebből 3 esetben a gépi jelölt hibás
  lett volna). A sorok 99,6%-a feloldott.
- *Golden record:* irányítószám-előtagonként egy település (többségi szavazás) és egy medián koordináta,
  kétlépéses kiugróérték-szűréssel az 1 milliós pontfelhőn.
- *PostGIS:* vevő–eladó távolság `ST_Distance`-szel (átlag ~600 km).
- *Idő és pénz:* naptár ünnepnapokkal és számolt Black Friday-jel; hétvégén az előző árfolyam kerül be
  `is_imputed` jelzővel; IPCA-láncindexszel reálérték.
- *SCD2:* a vevő lakóhelyének verziói (256 vevő költözött); a régi rendelés a régi lakóhelyhez kötődik.

**5. Csillagséma és KPI-k (`mart`).** Tények: `fact_order`, `fact_order_item`, `fact_review`,
`fact_seller_lead`; dimenziók: dátum, vevő (SCD2), eladó, termék, földrajz (település → állam → régió).
A tények **a betöltés ideje szerint inkrementálisak**, így a hetekkel később érkező kiszállítás vagy értékelés
is frissíti a régi sort. KPI-táblák: napi KPI-k, RFM, késési sávok (diszkretizálás), állami potenciál, tölcsér.

**6. Szövegindexelés.** Az értékelések az Elasticsearch `reviews` indexébe kerülnek portugál elemzővel. Az
elemzéshez minden szövegből **2–3 szavas kifejezéseket** nyerünk ki, mert egy szó a környezete nélkül
félrevezető: a „não foi entregue” (nem szállították ki) szavanként az „entregue” (kiszállítva) szót erősítené.
A leggyakoribb 2493 kifejezést a **DeepL** fordította magyarra; a fordítások a repóban vannak.

**Hibakezelés.** Átmeneti API-hiba: újrapróbálás. Hibás beérkező adag: a GX-kapu **blokkol**, semmi nem kerül a
`raw` rétegbe, a ráépülő lépések nem futnak, a szenzor megáll. Kevés hibás sor: karantén és figyelmeztetés.
Megbukó dbt teszt: a ráépülő modellek kimaradnak. Ugyanaz a nap kétszer: kulcs szerinti merge, azonos
végállapot. Hiba esetén a dashboardok a **legutóbbi ellenőrzött állapotot** mutatják. Élesben kipróbálva: egy
szándékosan elrontott adagot (353 negatív ár, 336 érvénytelen pontszám) a kapu megfogott, a nap hibátlan
újrafuttatása után a rendszer magától folytatta.

## 5. Elemzések és következtetések

Minden elemzés Dagster asset (`analysis_job`); a notebook (`notebooks/kovetkeztetesek.ipynb`) csak megjelenít.

**1. Késés és távolság hatása.** Mann–Whitney-próba: p < 1e-300, hatásméret r = 0,64. Ordinális logisztikus
regresszió: minden további késett nap 9,3%-kal csökkenti a jobb pontszám esélyét (OR = 0,907), maga a késés
ténye OR ≈ 0,15; a távolság hatása csekély (OR = 0,987 / 100 km). A kapcsolat dózisfüggő:

| Késési sáv | korán | időben | 1–3 nap | 4–7 nap | 8+ nap |
|---|---|---|---|---|---|
| Rendelés | 88 347 | 1273 | 1866 | 1787 | 2812 |
| Átlagpontszám | 4,30 | 4,02 | 3,29 | 2,11 | 1,68 |
| 1–2 pontos arány | 9% | 13% | 32% | 68% | 80% |

Északkeleten a rendelések 12,6%-a késik, kétszer annyi, mint délen és délkeleten. Összefüggést mértünk, nem
bizonyított okozatiságot, de a dózisfüggés erősíti az értelmezést.

**2. Piaci potenciál.** Log-log regresszió az államokra: rendelés/1000 fő ~ GDP/fő (R² = 0,58, rugalmasság 1,38).
A negatív maradékú államok a „vártnál kevesebbet vásárolnak”: Amazonas, Roraima, Amapá; abszolút számban a
Szövetségi Kerületben a legnagyobb a kiaknázatlan mennyiség (~1200 rendelés).

**3. Vásárlói szegmensek.** A vevők 3,0%-a tér vissza. KMeans (k = 4 a sziluett alapján): friss kis kosarú (38%),
friss nagy kosarú (30%), régi kis kosarú (29%) és visszatérő (3%) vevők. A gyakoriság alig szór, ezért a
szegmenseket a frissesség és a kosárérték választja el.

**4. Heti bevétel-előrejelzés.** Ridge-regresszió az előző 1–4 hét bevételéből, ünnep-, Black Friday- és
szezonjelzőkből, három egyszerű alapmodellhez mérve. **Gördülő, időrendi kiértékelés:** minden hétre újratanítjuk,
kizárólag az addigi hetekből (60 visszamért hét); a végén 4 hetes előrejelzés készül.

| Módszer | Átl. hiba (MAE, BRL/hét) | Torzítás | MAPE | A naivhoz képest |
|---|---|---|---|---|
| Ridge-regresszió | 35 446 | −14 845 | 16,1% | +2,6% |
| Előző hét (naiv) | 36 377 | −636 | 16,6% | 0 |
| 4 hetes mozgóátlag | 40 595 | −5483 | 19,1% | −11,6% |
| Szezonális naiv (52 hét) | 102 365 | −85 633 | 40,6% | −181% |

A modell csak 2,6%-kal jobb a „jövő héten annyi, mint ezen” szabálynál, és rendszeresen alulbecsül, mert a
gyorsan növekvő piactéren a múltból tanuló modell lemarad a növekedés mögött. A szezonális naiv azért rossz,
mert egy évvel korábban a piactér még sokkal kisebb volt. A Black Friday-csúcsot egyik módszer sem találja el:
egyetlen teljes Black Friday van az adatban, azt a modell előre nem láthatta. Következtetés: ~85 hét adatból a
heti bevétel nem jelezhető előre lényegesen jobban, mint a legegyszerűbb szabállyal – ezt kimutattuk, nem szépítettük.

**5. Marketingcsatornák.** Az organikus keresés (204 ezer BRL / 180 nap) és a fizetett keresés (152 ezer BRL)
hozza a legtöbb bevételt termelő eladót, ~11%-os konverzióval; a közösségi média konverziója 5%, az e-mailé 3%.
A konverzió szignifikánsan függ a forrástól (khi² p ≈ 1e-23). A leadek 14%-ánál a forrás ismeretlen (`unknown`);
ez hiányzó adat, nem csatorna, ezért a rangsorból kimarad.

**6. Panaszok szövege.** Az Elasticsearch `significant_terms` szerint a negatív értékelésekre legjellemzőbb
kifejezések: *não recebi* (nem kaptam meg), *não recebi o produto* (nem kaptam meg a terméket), *não chegou*
(nem érkezett meg), *não foi entregue* (nem szállították ki), *dinheiro de volta* (pénzvisszatérítés); a
késetteknél *passou do prazo* (lejárt a határidő), *atraso na entrega* (késés a kiszállításban). A panaszok tehát
a kézbesítésről szólnak, nem a termékről – összhangban az 1. kérdéssel.

## 6. Vizualizáció

**Szerepek.** A **Superset** a számokra ad választ (adattárház, SQL): 5 dashboard – *Értékesítés*, *Logisztika és
elégedettség*, *Piac és előrejelzés*, *Vásárlók és marketing*, *Adatminőség* –, kódból létrehozva, percenként
frissül, natív szűrőkkel, keresztszűréssel és lefúrással (régió → állam → település → eladó). A **Kibana** a
szövegre (Elasticsearch): kifejezésfelhők portugálul és magyarul, pontszámeloszlás késési sávonként, negatív
értékelések időben, mentett keresés.

**A diagramok a tárgyban tanult szabályok szerint készültek:**
- *Diagramtípus a kérdés szerint:* összehasonlítás → oszlop (késési sávok, kategóriák, csatornák), trend → vonal
  (heti bevétel, késési arány), kapcsolat → szórásdiagram (GDP/fő és rendelés/fő, buborék = népesség), eloszlás →
  hisztogram (szállítási idő), összetétel → kördiagram csak kevés kategóriánál.
- *Térkép:* soha nem darabszámot színezünk, hanem arányt (bevétel és rendelés 1000 lakosra, késési arány).
- *Színskálák:* nagysághoz egyszínű, világostól sötétig; előjeles eltéréshez divergáló, vörös–szürke–kék, a
  semleges közép pontosan 0%-nál; a sorrendi sávoknál (késés, pontszám) a színek is sorrendet követnek. A
  színsorokat színtévesztés-ellenőrző szkripttel validáltuk.
- *Tengelyek és címek:* az oszlopok 0-tól indulnak, a tengelyeken mértékegység; az elemző diagramok címe az
  üzenetet mondja ki (pl. „Minél nagyobb a késés, annál rosszabb az értékelés”).
- *Kiemelés spagetti helyett:* az előrejelzésen csak a tény (fekete), a modell (kék) és a naiv alapmodell
  (szürke) látszik. A heti trendek 2017-től indulnak, a félkész utolsó hetet nem rajzoljuk ki.

## 7. Tesztelés

| Típus | Eredmény |
|---|---|
| Egységteszt (66) | as-of maszkolás, szenzorlogika, városnév-illesztés, kifejezés-kinyerés, API-átalakítók, elemzések szintetikus adaton; az előrejelzés bizonyítottan nem lát a jövőbe |
| Integrációs (22) | idempotencia sorszámmal és ellenőrzőösszeggel, késve érkező adat, SCD2, PostGIS, árfolyam-pótlás, Elasticsearch ↔ ténytábla |
| Regressziós (5) | négy hónap KPI-jai egyeznek a Kaggle CSV-kből, a pipeline-tól függetlenül számolt értékekkel |
| Teljesítmény | egy napi partíció mediánja 40 mp (cél: < 60 mp) |
| Rendszerteszt | 7/7: minden szolgáltatás egészséges, 5 dashboard, 56 diagram lekérdezhető |
| API smoke (8) | mind az öt forrás elérhető, és a teljes 2016–2018-as időszakra ad adatot |
| Adatminőség | 78 dbt teszt a kész táblákon, több mint 500 GX-elvárás a beérkező adagokon |

Az integrációs teszt valódi hibát is talált: a felülírt értékelések elavult dokumentumként az indexben maradtak;
a javítás óta az index és a ténytábla sorszáma megegyezik.

## 8. Korlátok

- A regressziók összefüggést mutatnak, nem bizonyított okozatiságot.
- A teljes visszajátszás (2017-től, kb. percenként egy nap) ~10–11 óra; bemutatóhoz a kezdőnap későbbre állítható.
  A kezdőállapot egy futásban töltődik be, ezért a Dagster partíciótérképén a korábbi napok nem látszanak.
- Az IBGE 2018-ban népességbecslési módszertant váltott; a potenciál-elemzés a 2017-es népességgel számol.
- A térkép államszintű; településszinten a lefúró tábla használható.
- A specifikációra adott visszajelzés Grafana-felügyeletet és riasztást is említett, de ez a beadott
  specifikációban nem szerepelt, ezért nem készült el.
- Az Elasticsearch biztonsága ki van kapcsolva, a jelszavak a `.env`-ben vannak: helyi demó, élesben nem így lenne.
