"""A következtetés-notebook (kovetkeztetesek.ipynb) előállítása kódból.

A notebook csak megjelenít és magyaráz: az `analysis` sémából olvas, nem számol újra.
Előállítás és futtatás (a pipeline mappából, futó stack mellett):

    uv run python ../notebooks/build_notebook.py
    uv run jupyter nbconvert --to notebook --execute --inplace ../notebooks/kovetkeztetesek.ipynb
"""
from pathlib import Path

import nbformat as nbf

nb = nbf.v4.new_notebook()
cells = []


def md(text: str) -> None:
    cells.append(nbf.v4.new_markdown_cell(text.strip()))


def code(text: str) -> None:
    cells.append(nbf.v4.new_code_cell(text.strip()))


md("""
# Mercado Lens – következtetések

Brazil e-kereskedelmi piactér (Olist) elemzése: szállítási teljesítmény, vásárlói elégedettség és regionális értékesítés.

Ez a notebook **csak megjelenít és magyaráz**. Minden számot a Dagster `analysis_job` számol ki a `mart` csillagsémából,
és az `analysis` sémába írja; a notebook ezeket olvassa be. Így az eredmény újrafuttatható, és ugyanaz látszik
a Superset dashboardokon is.
""")

code("""
import matplotlib.pyplot as plt
import pandas as pd
from IPython.display import Markdown, display

from mercado_lens import resources

pd.set_option("display.max_colwidth", 200)
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")
plt.rcParams.update({"figure.figsize": (9, 4.2), "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.alpha": 0.25, "font.size": 10})
BLUE, RED, GREY = "#257de0", "#c8442f", "#8a8a8a"
# Késési sávok (sorrendi): a határidőn belüli sávok semleges szürkék, a késés egyszínű vörös ramppal sötétedik.
DELAY_COLORS = ["#9c9c9c", "#666666", "#fc9272", "#ef3b2c", "#99000d"]

findings = resources.read_sql("select * from analysis.findings order by question_no").set_index("question_no")


def finding(no: int) -> None:
    row = findings.loc[no]
    display(Markdown(f"> **Következtetés:** {row.headline}\\n>\\n> {row.detail}"))


status = resources.read_sql("select metric, value from dq.dq_pipeline_status order by sort_order")
display(Markdown(f"**Az adatok állapota:** a visszajátszás {status.iloc[0].value}-ig tart."))
status
""")

# ---------------------------------------------------------------- 1
md("""
## 1. Mennyire rontja a késés és a nagy távolság az értékelést?

**Módszer:** Mann–Whitney-próba (késett vs. időben érkezett rendelések pontszáma), majd ordinális logisztikus regresszió
(`statsmodels` `OrderedModel`): pontszám ~ késett napok + késett-e + távolság + szállítási díj aránya + tételszám + régió.
""")
code("""
buckets = resources.read_sql("select * from mart.mart_delivery_satisfaction order by delay_bucket")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4))
ax1.bar(buckets.delay_bucket.str[4:], buckets.avg_review_score.astype(float), color=DELAY_COLORS)
ax1.set_title("Minél nagyobb a késés, annál rosszabb az értékelés"); ax1.set_ylabel("Átlagos értékelés (1–5)"); ax1.set_ylim(0, 5); ax1.tick_params(axis="x", rotation=20)
for x, v in enumerate(buckets.avg_review_score.astype(float)):
    ax1.text(x, v + 0.05, f"{v:.2f}", ha="center")
ax2.bar(buckets.delay_bucket.str[4:], 100 * buckets.low_score_share.astype(float), color=DELAY_COLORS)
ax2.set_title("1–2 pontos értékelések aránya (%)"); ax2.tick_params(axis="x", rotation=20)
plt.tight_layout(); plt.show()
buckets[["delay_bucket", "orders", "avg_review_score", "low_score_share", "avg_delivery_days", "avg_distance_km"]]
""")
code("""
coefs = resources.read_sql("select label, odds_ratio, ci_low, ci_high, p_value from analysis.delay_effect")
main = coefs[~coefs.label.str.startswith("Régió")].iloc[::-1]
fig, ax = plt.subplots(figsize=(9, 3.2))
ax.errorbar(main.odds_ratio, main.label, xerr=[main.odds_ratio - main.ci_low, main.ci_high - main.odds_ratio], fmt="o", color=BLUE, capsize=4)
ax.axvline(1, color=RED, linestyle="--", linewidth=1)
ax.set_title("Esélyhányadosok (OR < 1: rontja a jobb pontszám esélyét), 95%-os konfidenciaintervallummal")
plt.tight_layout(); plt.show()
display(coefs)
display(resources.read_sql("select metric, value, note from analysis.delay_effect_summary"))
finding(1)
""")

# ---------------------------------------------------------------- 2
md("""
## 2. Mely államokban alacsony a rendelésszám a lakossághoz és a GDP-hez képest?

**Módszer:** log-log regresszió az államokra: rendelés/1000 fő ~ egy főre jutó GDP (IBGE SIDRA). A regressziós egyenes alatti
államok a gazdasági fejlettségükhöz képest keveset rendelnek: ez a kiaknázatlan piac.
""")
code("""
import numpy as np

pot = resources.read_sql("select * from analysis.state_potential order by rank")
fig, ax = plt.subplots(figsize=(9, 5))
colors = np.where(pot.performance_pct < 0, RED, BLUE)
ax.scatter(pot.gdp_per_capita_brl, pot.orders_per_1000, c=colors, s=np.sqrt(pot.population) / 25, alpha=0.75)
line = pot.sort_values("gdp_per_capita_brl")
ax.plot(line.gdp_per_capita_brl, line.expected_orders_per_1000, color=GREY, linestyle="--", label="GDP alapján várt érték")
for row in pot.itertuples():
    ax.annotate(row.state, (row.gdp_per_capita_brl, row.orders_per_1000), fontsize=8, xytext=(4, 3), textcoords="offset points")
ax.set_xscale("log"); ax.set_yscale("log")
ax.set_xlabel("Egy főre jutó GDP (BRL, 2017)"); ax.set_ylabel("Rendelés / 1000 lakos")
ax.set_title("Piaci potenciál: piros = a vártnál kevesebbet rendelő állam (a pont mérete a népesség)"); ax.legend()
plt.tight_layout(); plt.show()
display(pot[["state", "state_name", "region", "gdp_per_capita_brl", "orders_per_1000", "expected_orders_per_1000", "performance_pct", "potential_orders"]].head(10))
display(resources.read_sql("select * from analysis.state_potential_model"))
finding(2)
""")

# ---------------------------------------------------------------- 3
md("""
## 3. Vásárlói szegmensek (RFM + klaszterezés); mekkora a visszatérő vásárlók aránya?

**Módszer:** RFM-pontok (`mart.mart_rfm`) és KMeans a szabványosított R, F, M jellemzőkön; a klaszterszámot a sziluett-érték adja.
""")
code("""
rfm = resources.read_sql("select segment, count(*) as customers, avg(monetary) as avg_monetary, avg(recency_days) as avg_recency from mart.mart_rfm group by 1 order by 2 desc")
clusters = resources.read_sql("select * from analysis.customer_segments order by customers desc")
sil = resources.read_sql("select * from analysis.customer_segments_silhouette order by k")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4))
ax1.barh(rfm.segment[::-1], rfm.customers[::-1], color=BLUE); ax1.set_title("RFM-szegmensek (vevők száma)")
ax2.plot(sil.k, sil.silhouette, marker="o", color=BLUE)
chosen = sil[sil.chosen]
ax2.scatter(chosen.k, chosen.silhouette, color=RED, zorder=3, s=80, label="választott k")
ax2.set_title("Sziluett-érték a klaszterszám függvényében"); ax2.set_xlabel("k"); ax2.legend()
plt.tight_layout(); plt.show()
display(clusters)
display(resources.read_sql("select * from analysis.customer_summary"))
finding(3)
""")

# ---------------------------------------------------------------- 4
md("""
## 4. Heti bevétel előrejelzése ünnepek és a Black Friday hatásával

**Módszer:** Ridge-regresszió késleltetett értékekkel (1–4 hét), 4 hetes átlaggal, hét-az-évben és ünnep/Black Friday jelzőkkel,
három egyszerű alapmodellhez mérve. **Gördülő, időrendi kiértékelés:** minden hétre csak a megelőző hetekből tanul a modell.
""")
code("""
fc = resources.read_sql("select * from analysis.forecast order by week_start")
fc["week_start"] = pd.to_datetime(fc["week_start"])
actual = fc.dropna(subset=["actual"]).drop_duplicates("week_start")
ridge = fc[fc.model.str.startswith("Ridge")]
naive = fc[fc.model.str.contains("előző hét")]
fig, ax = plt.subplots(figsize=(11, 4.5))
ax.plot(actual.week_start, actual.actual, color="black", linewidth=1.8, label="Tényadat")
for data, color, name in ((ridge, BLUE, "Ridge"), (naive, GREY, "Alapmodell (előző hét)")):
    back, future = data[data.kind == "visszamérés"], data[data.kind == "előrejelzés"]
    ax.plot(back.week_start, back.prediction, color=color, linewidth=1.2, label=f"{name} – visszamérés")
    ax.plot(future.week_start, future.prediction, color=color, linestyle="--", marker="o", markersize=3, label=f"{name} – előrejelzés")
bf = pd.Timestamp("2017-11-20")
if actual.week_start.min() <= bf <= actual.week_start.max():
    ax.axvline(bf, color=RED, linestyle=":", linewidth=1); ax.text(bf, ax.get_ylim()[1] * 0.97, " Black Friday hete", color=RED, va="top")
ax.set_title("Heti bevétel (BRL): tény, gördülő visszamérés és 4 hetes előrejelzés"); ax.legend(fontsize=8)
plt.tight_layout(); plt.show()
display(resources.read_sql("select model_label, weeks, mae, bias, mape_pct, skill_vs_naive_pct from analysis.forecast_eval order by mae"))
finding(4)
""")

# ---------------------------------------------------------------- 5
md("""
## 5. Mely marketingcsatornák és üzleti szegmensek hozzák a legtöbb bevételt termelő eladókat?

**Módszer:** lead → szerződés konverzió forrásonként (khi-négyzet próba, Wilson-intervallum), a megkötött eladók szerződés utáni
180 napos piactéri bevétele forrásonként (Kruskal–Wallis), üzleti szegmensek bevétele.
""")
code("""
ch = resources.read_sql("select * from analysis.channel_performance order by conversion_rate")
seg = resources.read_sql("select * from analysis.segment_performance order by revenue_180d_brl desc limit 10")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.2))
ax1.barh(ch.origin, 100 * ch.conversion_rate, xerr=[100 * (ch.conversion_rate - ch.ci_low), 100 * (ch.ci_high - ch.conversion_rate)], color=BLUE, capsize=3)
ax1.set_title("Lead → szerződés konverzió (%), 95%-os Wilson-intervallummal")
ax2.barh(seg.business_segment[::-1], seg.revenue_180d_brl[::-1].astype(float), color=GREY)
ax2.set_title("Top üzleti szegmensek: az eladók 180 napos bevétele (BRL)")
plt.tight_layout(); plt.show()
display(ch.sort_values("revenue_180d_brl", ascending=False)[["origin", "leads", "closed_deals", "conversion_rate", "median_days_to_close", "sellers_with_sales", "revenue_180d_brl", "revenue_180d_per_deal_brl"]])
display(resources.read_sql("select * from analysis.channel_tests"))
finding(5)
""")

# ---------------------------------------------------------------- 6
md("""
## 6. Milyen gyakori kifejezések jelennek meg a negatív értékelésekben?

**Módszer:** az értékelésszövegek Elasticsearch-ben vannak. Szavak helyett **2–3 szavas kifejezéseket** számolunk
(egy szó a tagadás nélkül az ellenkezőjét sugallná: „não foi entregue” ≠ „entregue”). A `significant_terms` aggregáció azt
mutatja meg, mely kifejezések **felülreprezentáltak** egy szegmensben az összes szöveges értékeléshez képest. A magyar
megfelelőt a DeepL adta. Az interaktív nézet Kibanában van (`Értékelések – szövegelemzés` dashboard).
""")
code("""
terms = resources.read_sql("select * from analysis.complaint_terms")
terms["label"] = terms["term"] + terms["term_hu"].map(lambda hu: f" ({hu})" if hu else "")
fig, axes = plt.subplots(1, 3, figsize=(16, 5))
for ax, (segment, color) in zip(axes, (("Negatív értékelés (1–2 pont)", RED), ("Késett szállítás", "#d2693a"), ("Pozitív értékelés (5 pont)", BLUE))):
    top = terms[terms.segment == segment].nlargest(12, "score").iloc[::-1]
    ax.barh(top.label, top.share_in_segment_pct, color=color, label="szegmensben")
    ax.barh(top.label, top.share_in_background_pct, color="black", alpha=0.35, height=0.35, label="összes értékelésben")
    ax.set_title(segment, fontsize=10); ax.set_xlabel("értékelések %-a")
axes[0].legend(fontsize=8)
plt.tight_layout(); plt.show()
display(terms[terms.segment.str.startswith("Negatív")].nlargest(12, "score")[["term", "term_hu", "doc_count", "share_in_segment_pct", "share_in_background_pct", "score"]])
finding(6)
""")

md("""
## Korlátok

- A regresszió **összefüggést** mutat, nem bizonyított okozatiságot; a késés hatása viszont dózisfüggő, ami erősíti az értelmezést.
- A vevők ~97%-a egyszer vásárol, ezért az RFM gyakoriság-dimenziója alig differenciál – ez maga is üzleti következtetés.
- Az előrejelzéshez kb. 85 hét adat és egyetlen teljes Black Friday áll rendelkezésre; a modell előnye az alapmodellhez képest szerény.
- Az IBGE 2018-ban népességbecslési módszertant váltott; a potenciál-elemzés ezért a 2017-es népességgel számol.
- A városnevek entitásfeloldása gépi illesztés + kézi felülírás; a nem feloldható névváltozatok (jellemzően településrészek) az
  irányítószám-előtag többségi települése alapján kapnak helyet.
""")

nb["cells"] = cells
nb.metadata["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
target = Path(__file__).with_name("kovetkeztetesek.ipynb")
nbf.write(nb, target)
print(f"{len(cells)} cella -> {target}")
