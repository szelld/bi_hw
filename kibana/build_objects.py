"""A Kibana mentett objektumainak (saved_objects.ndjson) előállítása kódból.

Futtatás:  python kibana/build_objects.py     (a kimenetet a kibana-init konténer tölti be)
Tartalom: data view, mentett keresés, 9 vizualizáció (a szófelhők portugálul és magyarul) és a "Értékelések – szövegelemzés" dashboard.
"""
import json
from pathlib import Path

DATA_VIEW = "mercado-reviews-dv"
INDEX_REF = {"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DATA_VIEW}
NEGATIVE = "review_score <= 2 and has_comment : true"


def search_source(query: str = "") -> str:
    return json.dumps(
        {"query": {"query": query, "language": "kuery"}, "filter": [], "indexRefName": INDEX_REF["name"]}
    )


def visualization(vis_id: str, title: str, vis_type: str, aggs: list, params: dict, query: str = "", description: str = "",
                  colors: dict | None = None) -> dict:
    return {
        "type": "visualization",
        "id": vis_id,
        "attributes": {
            "title": title,
            "description": description,
            "version": 1,
            "uiStateJSON": json.dumps({"vis": {"colors": colors}}) if colors else "{}",
            "visState": json.dumps({"title": title, "type": vis_type, "aggs": aggs, "params": params}),
            "kibanaSavedObjectMeta": {"searchSourceJSON": search_source(query)},
        },
        "references": [INDEX_REF],
    }


COUNT = {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"}


def significant(field: str, size: int = 35) -> dict:
    # significant_terms: a szűrt halmazra (pl. negatív értékelések) a teljes indexhez képest jellemző szavak
    return {"id": "2", "enabled": True, "type": "significant_terms", "params": {"field": field, "size": size}, "schema": "segment"}


def terms(agg_id: str, field: str, schema: str, size: int = 10, order_by: str = "1", order: str = "desc") -> dict:
    return {
        "id": agg_id, "enabled": True, "type": "terms", "schema": schema,
        "params": {"field": field, "size": size, "order": order, "orderBy": order_by,
                   "otherBucket": False, "missingBucket": False},
    }


def tagcloud(palette: str) -> dict:
    """Kifejezésfelhő. A betűméret kódolja a súlyt, a szín nem hordoz információt. A Kibana tarka
    alappalettája marad: az egyszínű (vörös/zöld) paletták világos árnyalatai fehér háttéren
    olvashatatlanok voltak."""
    return {"scale": "linear", "orientation": "single", "minFontSize": 12, "maxFontSize": 44, "showLabel": False,
            "palette": {"type": "palette", "name": palette}}


# Pontszám 1–5: divergáló skála, két ellentétes egyszínű kar semleges szürke középponttal
# (validálva: karonként egy szín, monoton világosság, kontraszt >= 2:1 a fehér háttéren).
SCORE_COLORS = {"1": "#b2182b", "2": "#ef8a62", "3": "#9c9c9c", "4": "#67a9cf", "5": "#2166ac"}
# Késési sávok: sorrendi skála – a határidőn belüli sávok semleges szürkék, a késések egyszínű vörös
# ramppal sötétednek (validálva ugyanígy).
DELAY_COLORS = {
    "1 - korán": "#9c9c9c", "2 - időben": "#666666",
    "3 - 1–3 nap késés": "#fc9272", "4 - 4–7 nap késés": "#ef3b2c", "5 - 8+ nap késés": "#99000d",
}


def bars(mode: str, y_title: str) -> dict:
    # Halmozott oszlopoknál a jelmagyarázat vízszintesen, az ábra fölött: függőlegesen a Kibana fentről
    # lefelé sorolná a sorozatokat, miközben az oszlopban lentről felfelé halmozza őket (fordított irány).
    return {
        "type": "histogram",
        "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True, "style": {},
                          "scale": {"type": "linear"}, "labels": {"show": True, "filter": True, "truncate": 100}, "title": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left", "show": True, "style": {},
                       "scale": {"type": "linear", "mode": mode},
                       "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100}, "title": {"text": y_title}}],
        "seriesParams": [{"show": True, "type": "histogram", "mode": "stacked", "data": {"label": "Count", "id": "1"},
                          "valueAxis": "ValueAxis-1", "drawLinesBetweenPoints": True, "lineWidth": 2, "showCircles": True}],
        "addTooltip": True, "addLegend": True, "legendPosition": "top", "times": [], "addTimeMarker": False,
        "labels": {"show": False}, "thresholdLine": {"show": False, "value": 10, "width": 1, "style": "full", "color": "#E7664C"},
        "palette": {"type": "palette", "name": "default"}, "detailedTooltip": True, "truncateLegend": True, "maxLegendLines": 1,
        "radiusRatio": 0,
    }


objects = [
    {
        "type": "index-pattern",
        "id": DATA_VIEW,
        "attributes": {"title": "reviews", "name": "Értékelések (reviews)", "timeFieldName": "review_date"},
        "references": [],
    },
    {
        "type": "search",
        "id": "mercado-negative-reviews",
        "attributes": {
            "title": "Negatív értékelések (1–2 pont, szöveggel)",
            "description": "A legfrissebb negatív, szöveges értékelések.",
            "columns": ["review_score", "delay_bucket", "customer_state", "category", "comment_message"],
            "sort": [["review_date", "desc"]],
            "kibanaSavedObjectMeta": {"searchSourceJSON": search_source(NEGATIVE)},
        },
        "references": [INDEX_REF],
    },
    visualization(
        "mercado-neg-cloud", "Mire panaszkodnak? – a negatív értékelésekre jellemző kifejezések", "tagcloud",
        [COUNT, significant("phrases")], tagcloud("default"), NEGATIVE,
    ),
    visualization(
        "mercado-late-cloud", "A késett szállítások értékeléseire jellemző kifejezések", "tagcloud",
        [COUNT, significant("phrases")], tagcloud("default"), "is_late : true and has_comment : true",
    ),
    visualization(
        "mercado-pos-cloud", "Minek örülnek? – az 5 pontos értékelésekre jellemző kifejezések", "tagcloud",
        [COUNT, significant("phrases")], tagcloud("default"), "review_score : 5 and has_comment : true",
    ),
    visualization(
        "mercado-neg-cloud-hu", "Mire panaszkodnak? – magyarul", "tagcloud",
        [COUNT, significant("phrases_hu")], tagcloud("default"), NEGATIVE,
    ),
    visualization(
        "mercado-late-cloud-hu", "A késett szállítások értékelései – magyarul", "tagcloud",
        [COUNT, significant("phrases_hu")], tagcloud("default"), "is_late : true and has_comment : true",
    ),
    visualization(
        "mercado-pos-cloud-hu", "Minek örülnek? – magyarul", "tagcloud",
        [COUNT, significant("phrases_hu")], tagcloud("default"), "review_score : 5 and has_comment : true",
    ),
    visualization(
        "mercado-score-by-delay", "Késéssel eltűnnek az 5 pontos értékelések (pontszámeloszlás késési sávonként, %)", "histogram",
        [COUNT, terms("2", "delay_bucket", "segment", 6, "_key", "asc"), terms("3", "review_score", "group", 5, "_key", "desc")],
        bars("percentage", "Értékelések aránya"), colors=SCORE_COLORS,
    ),
    visualization(
        "mercado-negative-over-time", "Negatív értékelések hetente, késési sáv szerint", "histogram",
        # A sávokra bontás áll elöl, a hetekre bontás azon belül: így a sorozatok sorrendje mindig a sávok
        # sorrendje (korán -> 8+ nap). Fordítva a Kibana az első előfordulás sorrendjét venné, és mivel
        # 2016 végén a kevés negatív értékelés mind 8+ napot késett, az került volna előre.
        [
            COUNT,
            terms("2", "delay_bucket", "group", 6, "_key", "asc"),
            {"id": "3", "enabled": True, "type": "date_histogram", "schema": "segment",
             "params": {"field": "review_date", "useNormalizedEsInterval": True, "scaleMetricValues": False,
                        "interval": "w", "drop_partials": False, "min_doc_count": 1, "extended_bounds": {}}},
        ],
        bars("normal", "Negatív értékelések száma"), "review_score <= 2", colors=DELAY_COLORS,
    ),
    visualization(
        "mercado-negative-categories", "Negatív értékelések termékkategória és állam szerint", "table",
        [COUNT, terms("2", "category", "bucket", 15), terms("3", "customer_state", "bucket", 3)],
        {"perPage": 12, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": False, "totalFunc": "sum",
         "percentageCol": "", "autoFitRowToContent": False},
        "review_score <= 2",
    ),
]

PANELS = [
    # (típus, azonosító, x, y, szélesség, magasság) – a rács 48 oszlopos; bal: portugál, jobb: magyar
    ("visualization", "mercado-neg-cloud", 0, 0, 24, 16),
    ("visualization", "mercado-neg-cloud-hu", 24, 0, 24, 16),
    ("visualization", "mercado-late-cloud", 0, 16, 24, 16),
    ("visualization", "mercado-late-cloud-hu", 24, 16, 24, 16),
    ("visualization", "mercado-score-by-delay", 0, 32, 24, 15),
    ("visualization", "mercado-negative-over-time", 24, 32, 24, 15),
    ("visualization", "mercado-pos-cloud", 0, 47, 24, 15),
    ("visualization", "mercado-pos-cloud-hu", 24, 47, 24, 15),
    ("visualization", "mercado-negative-categories", 0, 62, 48, 15),
    ("search", "mercado-negative-reviews", 0, 77, 48, 20),
]

panels, references = [], []
for index, (panel_type, object_id, x, y, w, h) in enumerate(PANELS, start=1):
    key = str(index)
    panels.append({
        "version": "8.15.3", "type": panel_type, "panelIndex": key, "panelRefName": f"panel_{key}",
        "gridData": {"x": x, "y": y, "w": w, "h": h, "i": key}, "embeddableConfig": {"enhancements": {}},
    })
    references.append({"name": f"{key}:panel_{key}", "type": panel_type, "id": object_id})

objects.append({
    "type": "dashboard",
    "id": "mercado-reviews",
    "attributes": {
        "title": "Értékelések – szövegelemzés",
        "description": "Portugál nyelvű értékelésszövegek: mire panaszkodnak a vevők, és hogyan függ ez össze a késéssel?",
        "panelsJSON": json.dumps(panels),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
        "timeRestore": True,
        "timeFrom": "2016-09-01T00:00:00.000Z",
        "timeTo": "2018-12-31T00:00:00.000Z",
        "version": 1,
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})},
    },
    "references": references,
})

target = Path(__file__).with_name("saved_objects.ndjson")
target.write_text("\n".join(json.dumps(obj, ensure_ascii=False) for obj in objects) + "\n", encoding="utf-8", newline="\n")
print(f"{len(objects)} objektum -> {target}")
