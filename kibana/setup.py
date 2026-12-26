"""Niveau 3 : prépare l'index Elasticsearch (`index`) et le tableau de bord Kibana (`dashboard`)."""
import json
import os
import sys

import requests

INDEX = os.environ["ES_INDEX"]
INDEX_FENETRES = os.environ["ES_INDEX_FENETRES"]
COULEURS = {"Data": "#257de0", "Développement": "#f47230", "Sécurité": "#00b894", "Cloud": "#f2a600", 
            "Autre IT": "#ee7fac", "Non IT": "#8a8f98", "IT": "#257de0"}


def creer_index():
    kw, texte = {"type": "keyword"}, {"type": "text"}
    champs = {nom: kw for nom in ("id", "source", "entreprise", "lieu", "url", "page", "domaine", "categorie",
                                  "domaine_mots_cles", "domaine_ml", "mots_trouves", "ville", "mode_travail",
                                  "type_contrat", "duree", "experience", "formation", "contact")}
    champs |= {
        "titre": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
        "texte": texte, "confiance": {"type": "float"}, "accord": {"type": "boolean"},
        "recu_le": {"type": "date"}, "date_publication": {"type": "date", "ignore_malformed": True},
        "date_limite": {"type": "date"}, "nb_postes": {"type": "integer"}, "cloturee": {"type": "boolean"},
    }
    _creer(INDEX, champs)
    _creer(INDEX_FENETRES, {"id": kw, "domaine": kw, "categorie": kw, "offres": {"type": "integer"},
                            "fenetre_debut": {"type": "date"}, "fenetre_fin": {"type": "date"}})


def _creer(index, champs):
    url = f"{os.environ['ES_URL']}/{index}"
    if requests.head(url, timeout=30).status_code == 200:
        r = requests.put(f"{url}/_mapping", timeout=30, json={"properties": champs})
        r.raise_for_status()
        print(f"Index {index} déjà présent, champs mis à jour.")
        return
    r = requests.put(url, timeout=30, json={
        "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "2s"},
        "mappings": {"properties": champs},
    })
    r.raise_for_status()
    print(f"Index {index} créé.")


LIBELLES = {"domaine": "Domaine", "categorie": "Catégorie", "domaine_mots_cles": "Mots-clés", "domaine_ml": "MLlib",
            "mots_trouves": "Mot-clé", "entreprise": "Entreprise", "type_contrat": "Contrat"}


def terms(ident, champ, schema, taille=10):
    return {"id": ident, "enabled": True, "type": "terms", "schema": schema, "params": {
        "field": champ, "customLabel": LIBELLES[champ], "size": taille, "order": "desc", "orderBy": "1"}}


COMPTE = {"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {"customLabel": "Offres"}}

SOMME = {"id": "1", "enabled": True, "type": "sum", "schema": "metric", "params": {"field": "offres", "customLabel": "Offres"}}


def barres(type_vis, horizontal, legende=True):
    cote_cat, cote_val = ("left", "bottom") if horizontal else ("bottom", "left")
    return {
        "type": type_vis, "addTooltip": True, "addLegend": legende, "legendPosition": "right", "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": cote_cat, "show": True,
                          "scale": {"type": "linear"}, "labels": {"show": True, "truncate": 200, "rotate": 0}, "title": {}, "style": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "Axe", "type": "value", "position": cote_val, "show": True,
                       "scale": {"type": "linear", "mode": "normal"}, "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                       "title": {"text": "Offres"}, "style": {}}],
        "seriesParams": [{"show": True, "type": "histogram", "mode": "stacked", "data": {"id": "1", "label": "Offres"},
                          "valueAxis": "ValueAxis-1", "drawLinesBetweenPoints": True, "showCircles": True}],
    }


def visualisations():
    # Une barre par fenêtre calculée par Spark. Un axe de temps les regrouperait selon la période affichée.
    par_fenetre = {"id": "2", "enabled": True, "type": "terms", "schema": "segment", "params": {
        "field": "fenetre_debut", "size": 12, "order": "desc", "orderBy": "_key",
        "customLabel": "Début de la fenêtre (la plus récente à gauche)"}}
    return {
        "total": ("Offres classées", "metric", {
            "type": "metric", "addTooltip": True, "addLegend": False,
            "metric": {"metricColorMode": "None", "colorSchema": "Green to Red", "colorsRange": [{"from": 0, "to": 1000000}],
                       "labels": {"show": True}, "style": {"fontSize": 48, "bgColor": False, "labelColor": False, "subText": ""}},
        }, [COMPTE]),
        "categories": ("IT et non IT", "histogram", barres("histogram", False, legende=False),
                       [COMPTE, terms("2", "categorie", "segment"), terms("3", "domaine", "group")]),
        "domaines": ("Répartition par domaine", "pie", {
            "type": "pie", "addTooltip": True, "legendDisplay": "show", "legendPosition": "right", "isDonut": True,
            "labels": {"show": True, "values": True, "valuesFormat": "percent", "last_level": True, "truncate": 100},
        }, [COMPTE, terms("2", "domaine", "segment")]),
        "fenetres": ("Offres par domaine, 12 dernières fenêtres de 10 minutes (calcul Spark)", "histogram", barres("histogram", False),
                     [SOMME, par_fenetre, terms("3", "domaine", "group")]),
        "mots": ("Mots-clés les plus fréquents", "horizontal_bar", barres("histogram", True, legende=False),
                 [COMPTE, terms("2", "mots_trouves", "segment", 15)]),
        "entreprises": ("Entreprises qui recrutent, par domaine", "horizontal_bar", barres("histogram", True),
                        [COMPTE, terms("2", "entreprise", "segment", 12), terms("3", "domaine", "group")]),
        "contrats": ("Types de contrat", "horizontal_bar", barres("histogram", True),
                     [COMPTE, terms("2", "type_contrat", "segment"), terms("3", "domaine", "group")]),
        "accord": ("Accord entre mots-clés et MLlib", "table", {
            "perPage": 10, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": False, "percentageCol": "",
        }, [COMPTE, terms("2", "domaine_mots_cles", "bucket"), terms("3", "domaine_ml", "bucket")]),
    }


def objets():
    ref_index = {"id": INDEX, "type": "index-pattern"}
    source = json.dumps({"query": {"query": "", "language": "kuery"}, "filter": [],
                         "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})
    ref_source = [{**ref_index, "name": "kibanaSavedObjectMeta.searchSourceJSON.index"}]
    yield {"id": INDEX, "type": "index-pattern", "references": [],
           "attributes": {"title": INDEX, "name": "Offres classées", "timeFieldName": "recu_le"}}

    yield {"id": INDEX_FENETRES, "type": "index-pattern", "references": [],
           # Pas de champ de temps : les dernières fenêtres restent visibles quelle que soit la période choisie.
           "attributes": {"title": INDEX_FENETRES, "name": "Offres par fenêtre", "fieldFormatMap": json.dumps(
               {"fenetre_debut": {"id": "date", "params": {"pattern": "DD/MM HH:mm"}}})}}

    for ident, (titre, type_vis, params, aggs) in visualisations().items():
        yield {"id": f"offres-{ident}", "type": "visualization", "references": [
            {**ref_source[0], "id": INDEX_FENETRES if ident == "fenetres" else INDEX}], "attributes": {
            "title": titre, "description": "", "version": 1,
            "visState": json.dumps({"title": titre, "type": type_vis, "aggs": aggs, "params": params}),
            "uiStateJSON": json.dumps({"vis": {"colors": COULEURS}}),
            "kibanaSavedObjectMeta": {"searchSourceJSON": source},
        }}

    yield {"id": "offres-liste", "type": "search", "references": ref_source, "attributes": {
        "title": "Dernières offres", "description": "", "sort": [["recu_le", "desc"]],
        "columns": ["titre", "entreprise", "categorie", "domaine", "type_contrat", "ville", "mode_travail", "date_limite", "nb_postes", "source"],
        "kibanaSavedObjectMeta": {"searchSourceJSON": source},
    }}

    disposition = [  # id, type, x, y, largeur, hauteur
        ("total", "visualization", 0, 0, 7, 12), ("categories", "visualization", 7, 0, 9, 12),
        ("domaines", "visualization", 16, 0, 13, 12), ("fenetres", "visualization", 29, 0, 19, 12), ("mots", "visualization", 0, 12, 11, 16),
        ("contrats", "visualization", 11, 12, 12, 16), ("entreprises", "visualization", 23, 12, 13, 16),
        ("accord", "visualization", 36, 12, 12, 16),
        ("liste", "search", 0, 28, 48, 18),
    ]
    panneaux = [{"panelIndex": i, "type": t, "panelRefName": f"panel_{i}", "embeddableConfig": {},
                 "gridData": {"i": i, "x": x, "y": y, "w": w, "h": h}} for i, t, x, y, w, h in disposition]
    yield {"id": "offres-emploi", "type": "dashboard",
           "references": [{"name": f"{i}:panel_{i}", "type": t, "id": f"offres-{i}"} for i, t, *_ in disposition],
           "attributes": {
               "title": "Offres d'emploi par domaine", "description": "Kafka, Spark Streaming et MLlib", "version": 1,
               "panelsJSON": json.dumps(panneaux), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
               "timeRestore": True, "timeFrom": "now-24h", "timeTo": "now", "refreshInterval": {"pause": False, "value": 10000},
               "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})},
           }}


def creer_tableau_de_bord():
    ndjson = "\n".join(json.dumps(o) for o in objets())
    r = requests.post(f"{os.environ['KIBANA_URL']}/api/saved_objects/_import", params={"overwrite": "true"},
                      headers={"kbn-xsrf": "true"}, files={"file": ("objets.ndjson", ndjson)}, timeout=120)
    r.raise_for_status()
    resultat = r.json()
    if not resultat["success"]:
        sys.exit(f"Import Kibana incomplet : {json.dumps(resultat, ensure_ascii=False)}")
    print(f"{resultat['successCount']} objets importés dans Kibana.")


{"index": creer_index, "dashboard": creer_tableau_de_bord}[sys.argv[1]]()
