"""Generate kibana/dashboard.ndjson (Kibana saved objects) from Python.

Run `python kibana/build_dashboard.py` after changing a panel; the DAG task
`setup_kibana_dashboard` imports the generated file with overwrite=true.
"""
from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).with_name("dashboard.ndjson")
VERSION = "8.15.3"


def search_source(query: str = "") -> str:
    return json.dumps({
        "query": {"query": query, "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    })


def vis(vis_id: str, title: str, index: str, vis_type: str, aggs: list, params: dict, query: str = "") -> dict:
    return {
        "id": vis_id,
        "type": "visualization",
        "attributes": {
            "title": title,
            "description": "",
            "uiStateJSON": "{}",
            "version": 1,
            "visState": json.dumps({"title": title, "type": vis_type, "aggs": aggs, "params": params}),
            "kibanaSavedObjectMeta": {"searchSourceJSON": search_source(query)},
        },
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": index}],
    }


def metric_agg(agg_id, agg_type, field=None, label=None, **extra):
    params = {"field": field} if field else {}
    if label:
        params["customLabel"] = label
    params.update(extra)
    return {"id": agg_id, "enabled": True, "type": agg_type, "schema": "metric", "params": params}


def terms(agg_id, field, schema="bucket", size=10, order="desc", order_by="1", label=None):
    params = {"field": field, "size": size, "order": order, "orderBy": order_by,
              "otherBucket": False, "missingBucket": False}
    if label:
        params["customLabel"] = label
    return {"id": agg_id, "enabled": True, "type": "terms", "schema": schema, "params": params}


def date_hist(agg_id, field="date"):
    return {"id": agg_id, "enabled": True, "type": "date_histogram", "schema": "segment",
            "params": {"field": field, "interval": "d", "min_doc_count": 1, "extended_bounds": {},
                       "useNormalizedEsInterval": True, "scaleMetricValues": False, "drop_partials": False}}


TABLE_PARAMS = {"perPage": 15, "showPartialRows": False, "showMetricsAtAllLevels": False,
                "showTotal": False, "totalFunc": "sum", "percentageCol": "", "autoFitRowToContent": False}


def xy_params(chart_type: str, y_title: str, interpolate: str = "linear") -> dict:
    return {
        "type": chart_type,
        "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                          "style": {}, "scale": {"type": "linear"}, "labels": {"show": True, "filter": True, "truncate": 100},
                          "title": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left", "show": True,
                       "style": {}, "scale": {"type": "linear", "mode": "normal", "defaultYExtents": True, "setYExtents": False},
                       "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                       "title": {"text": y_title}}],
        "seriesParams": [{"show": True, "type": chart_type, "mode": "normal", "data": {"label": y_title, "id": "1"},
                          "valueAxis": "ValueAxis-1", "drawLinesBetweenPoints": True, "lineWidth": 2,
                          "interpolate": interpolate, "showCircles": True, "circlesRadius": 2}],
        "addTooltip": True, "addLegend": True, "legendPosition": "right", "times": [],
        "addTimeMarker": False, "truncateLegend": True, "maxLegendLines": 1,
        "thresholdLine": {"show": False, "value": 10, "width": 1, "style": "full", "color": "#E7664C"},
        "labels": {}, "palette": {"type": "palette", "name": "default"},
    }


def metric_params(font_size=36):
    return {"addTooltip": True, "addLegend": False, "type": "metric",
            "metric": {"percentageMode": False, "useRanges": False, "colorSchema": "Green to Red",
                       "metricColorMode": "None", "colorsRange": [{"from": 0, "to": 10000}],
                       "labels": {"show": True}, "invertColors": False,
                       "style": {"bgFill": "#000", "bgColor": False, "labelColor": False, "subText": "",
                                 "fontSize": font_size}}}


INTRO = """#### Prix des carburants en France

Prix quotidiens des stations-service, croisés avec le cours du Brent (FRED), le taux EUR/USD (BCE)
et le calendrier (jours fériés, vacances scolaires).

La prévision porte sur la variation du prix médian à 7 jours, par département et par carburant
(modèle GBT, comparé à une prévision de persistance). Une recommandation est affichée lorsque la
variation prévue dépasse 1 centime par litre. Si le modèle fait moins bien que la référence sur les
derniers jours, la prévision est signalée comme peu fiable.

Carte : prix du gazole au dernier relevé, du vert (moins cher) au rouge (plus cher)."""

objects = [
    vis("fuel-intro", "Présentation", "fuel-market-daily", "markdown", [],
        {"fontSize": 11, "openLinksInNewTab": False, "markdown": INTRO}),

    vis("fuel-reco-france", "France : prévision à 7 jours par carburant", "fuel-forecast-latest", "table",
        [metric_agg("1", "max", "median_price", "Prix médian aujourd'hui (€/L)"),
         metric_agg("3", "max", "predicted_chg_7d", "Variation prévue J+7 (€/L)"),
         metric_agg("4", "max", "predicted_price_d7", "Prix prévu J+7 (€/L)"),
         terms("2", "fuel", size=6, order="asc", order_by="_key", label="Carburant"),
         terms("5", "recommendation", size=1, label="Recommandation")],
        TABLE_PARAMS, 'department_code : "FR"'),

    vis("fuel-reco-gazole-depts", "Gazole : variation prévue à 7 jours par région (€/L)", "fuel-forecast-latest",
        "horizontal_bar",
        [metric_agg("1", "avg", "predicted_chg_7d", "Variation prévue (€/L)"),
         terms("2", "region_name", schema="segment", size=20, order="asc", order_by="1", label="Région")],
        {**xy_params("histogram", "€/L"),
         "type": "histogram",
         "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "left", "show": True,
                           "style": {}, "scale": {"type": "linear"},
                           "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 200}, "title": {}}],
         "valueAxes": [{"id": "ValueAxis-1", "name": "BottomAxis-1", "type": "value", "position": "bottom",
                        "show": True, "style": {}, "scale": {"type": "linear", "mode": "normal"},
                        "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                        "title": {"text": "€/L"}}],
         "seriesParams": [{"show": True, "type": "histogram", "mode": "normal",
                           "data": {"label": "Variation prévue (€/L)", "id": "1"}, "valueAxis": "ValueAxis-1"}],
         "addLegend": False},
        'fuel : "gazole" and not department_code : "FR"'),

    vis("fuel-national-prices", "Prix médian national par carburant (€/L)", "fuel-market-daily", "line",
        [metric_agg("1", "avg", "median_price", "Prix médian (€/L)"), date_hist("2"),
         terms("3", "fuel", schema="group", size=6, order="asc", order_by="_key")],
        xy_params("line", "€/L"), 'department_code : "FR" and not fuel : "e85" and not fuel : "gplc"'),

    vis("fuel-brent", "Prix du Brent (€/L)", "fuel-context-daily", "line",
        [metric_agg("1", "avg", "brent_eur_l", "Brent (€/L)"), date_hist("2")],
        xy_params("line", "€/L")),

    vis("fuel-spread", "Écart entre le prix du gazole et le Brent (€/L)", "fuel-market-daily", "line",
        [metric_agg("1", "avg", "spread_vs_crude_eur_l", "Écart pompe - Brent (€/L)"), date_hist("2")],
        xy_params("line", "€/L"), 'department_code : "FR" and fuel : "gazole"'),

    vis("fuel-model-mae", "Erreur moyenne à 7 jours (centimes par litre)", "fuel-model-metrics", "metric",
        [metric_agg("1", "top_hits", "model_mae_cents", "Modèle GBT", aggregate="concat", size=1,
                    sortField="date", sortOrder="desc"),
         metric_agg("2", "top_hits", "baseline_mae_cents", "Persistance", aggregate="concat", size=1,
                    sortField="date", sortOrder="desc"),
         metric_agg("3", "top_hits", "model_directional_accuracy", "Sens de variation correct (part)",
                    aggregate="concat", size=1, sortField="date", sortOrder="desc")],
        metric_params(28), 'model_used : "gbt"'),

    vis("fuel-cheapest-gazole", "Gazole : stations les moins chères", "fuel-stations-latest", "table",
        [metric_agg("1", "min", "price_eur_l", "Prix (€/L)"),
         terms("2", "city", size=15, order="asc", label="Ville"),
         terms("3", "address.raw", size=1, order="asc", label="Adresse"),
         terms("4", "department_name", size=1, order="asc", label="Département")],
        TABLE_PARAMS, 'fuel : "gazole" and is_fresh_price : true'),

    vis("fuel-anomalies", "Stations anormalement chères par département", "fuel-stations-latest", "table",
        [metric_agg("1", "count", label="Stations en anomalie"),
         metric_agg("3", "avg", "fill_up_extra_cost_eur", "Surcoût moyen d'un plein de 50 L (€)"),
         terms("2", "department_name", size=15, label="Département")],
        TABLE_PARAMS, "is_overpriced_anomaly : true"),

    vis("fuel-motorway", "Prix moyen sur autoroute et sur route (€/L)", "fuel-stations-latest", "histogram",
        [metric_agg("1", "avg", "price_eur_l", "Prix moyen (€/L)"),
         {**terms("2", "fuel", schema="segment", size=6, order="asc", order_by="_key")},
         {**terms("3", "road_type", schema="group", size=2, order="asc", order_by="_key")}],
        {**xy_params("histogram", "€/L"),
         "seriesParams": [{"show": True, "type": "histogram", "mode": "normal",
                           "data": {"label": "Prix moyen (€/L)", "id": "1"}, "valueAxis": "ValueAxis-1"}]},
        "is_fresh_price : true"),

    vis("fuel-dept-forecast", "Gazole : variation prévue à J+7 par département", "fuel-forecast-latest", "table",
        [metric_agg("1", "max", "predicted_chg_7d", "Variation prévue J+7 (€/L)"),
         metric_agg("3", "max", "median_price", "Prix médian (€/L)"),
         metric_agg("4", "max", "savings_50l_eur", "Enjeu sur un plein de 50 L (€)"),
         terms("2", "department_name", size=15, label="Département")],
        TABLE_PARAMS, 'fuel : "gazole" and not department_code : "FR"'),
]

# ----------------------------------------------------------------------- map
map_layers = [
    {"id": "basemap", "label": None, "minZoom": 0, "maxZoom": 24, "alpha": 1, "visible": True,
     "style": {"type": "EMS_VECTOR_TILE", "color": ""}, "includeInFitToBounds": True,
     "type": "EMS_VECTOR_TILE",
     "sourceDescriptor": {"type": "EMS_TMS", "isAutoSelect": True, "lightModeDefault": "road_map_desaturated"}},
    {"id": "stations", "label": "Stations - prix du gazole", "minZoom": 0, "maxZoom": 24, "alpha": 0.85,
     "visible": True, "includeInFitToBounds": True, "type": "GEOJSON_VECTOR", "joins": [],
     "sourceDescriptor": {"type": "ES_SEARCH", "id": "stations-src", "geoField": "location",
                          "filterByMapBounds": True,
                          "tooltipProperties": ["address", "city", "price_eur_l", "price_level",
                                                "gap_vs_dept_eur", "road_type"],
                          "sortField": "price_eur_l", "sortOrder": "asc", "scalingType": "LIMIT",
                          "topHitsSplitField": "", "topHitsSize": 1,
                          "indexPatternRefName": "layer_1_source_index_pattern",
                          "applyGlobalQuery": True, "applyGlobalTime": True, "applyForceRefresh": True},
     "style": {"type": "VECTOR", "isTimeAware": True, "properties": {
         "icon": {"type": "STATIC", "options": {"value": "marker"}},
         "fillColor": {"type": "DYNAMIC", "options": {
             "color": "Green to Red", "colorCategory": "palette_0",
             "field": {"name": "price_eur_l", "origin": "source"},
             "fieldMetaOptions": {"isEnabled": True, "sigma": 2}, "type": "ORDINAL", "useCustomColorRamp": False}},
         "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
         "lineWidth": {"type": "STATIC", "options": {"size": 0}},
         "iconSize": {"type": "STATIC", "options": {"size": 4}},
         "iconOrientation": {"type": "STATIC", "options": {"orientation": 0}},
         "labelText": {"type": "STATIC", "options": {"value": ""}},
         "labelZoomRange": {"options": {"useLayerZoomRange": True, "minZoom": 0, "maxZoom": 24}},
         "labelColor": {"type": "STATIC", "options": {"color": "#000000"}},
         "labelSize": {"type": "STATIC", "options": {"size": 14}},
         "labelBorderColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
         "symbolizeAs": {"options": {"value": "circle"}},
         "labelBorderSize": {"options": {"size": "SMALL"}},
         "labelPosition": {"options": {"position": "CENTER"}}}},
     "query": {"query": 'fuel : "gazole" and is_fresh_price : true', "language": "kuery"}},
]
objects.append({
    "id": "fuel-map",
    "type": "map",
    "attributes": {
        "title": "Carte des prix du gazole (dernier relevé)",
        "description": "",
        "mapStateJSON": json.dumps({"zoom": 4.6, "center": {"lon": 2.4, "lat": 46.6},
                                    "timeFilters": {"from": "now-30d", "to": "now"},
                                    "refreshConfig": {"isPaused": True, "interval": 0},
                                    "query": {"query": "", "language": "kuery"}, "filters": [],
                                    "settings": {"autoFitToDataBounds": False}}),
        "layerListJSON": json.dumps(map_layers),
        "uiStateJSON": json.dumps({"isLayerTOCOpen": False, "openTOCDetails": []}),
    },
    "references": [{"name": "layer_1_source_index_pattern", "type": "index-pattern", "id": "fuel-stations-latest"}],
})

# ----------------------------------------------------------------- dashboard
LAYOUT = [  # (object id, type, x, y, w, h)
    ("fuel-intro", "visualization", 0, 0, 16, 14),
    ("fuel-reco-france", "visualization", 16, 0, 32, 14),
    ("fuel-national-prices", "visualization", 0, 14, 24, 14),
    ("fuel-brent", "visualization", 24, 14, 24, 14),
    ("fuel-map", "map", 0, 28, 28, 26),
    ("fuel-reco-gazole-depts", "visualization", 28, 28, 20, 13),
    ("fuel-model-mae", "visualization", 28, 41, 20, 13),
    ("fuel-dept-forecast", "visualization", 0, 54, 24, 16),
    ("fuel-spread", "visualization", 24, 54, 24, 16),
    ("fuel-cheapest-gazole", "visualization", 0, 70, 24, 18),
    ("fuel-anomalies", "visualization", 24, 70, 24, 18),
    ("fuel-motorway", "visualization", 0, 88, 48, 17),
]
panels, refs = [], []
for i, (obj_id, obj_type, x, y, w, h) in enumerate(LAYOUT, start=1):
    panels.append({"version": VERSION, "type": obj_type, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)},
                   "panelIndex": str(i), "embeddableConfig": {"enhancements": {}}, "panelRefName": f"panel_{i}"})
    refs.append({"name": f"{i}:panel_{i}", "type": obj_type, "id": obj_id})

objects.append({
    "id": "fuel-dashboard",
    "type": "dashboard",
    "attributes": {
        "title": "Prix des carburants en France",
        "description": "Prix des stations, Brent, EUR/USD et calendrier ; prévision à 7 jours",
        "panelsJSON": json.dumps(panels),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                   "syncTooltips": False, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": "now-35d", "timeTo": "now",
        "refreshInterval": {"pause": True, "value": 0},
        "version": 1,
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": []})},
    },
    "references": refs,
})

OUT.write_text("\n".join(json.dumps(o, ensure_ascii=False) for o in objects) + "\n", encoding="utf-8")
print(f"Wrote {len(objects)} saved objects to {OUT}")
