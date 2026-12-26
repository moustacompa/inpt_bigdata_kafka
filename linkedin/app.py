"""Interface web : liste des pages LinkedIn à lire, marche/arrêt, offres classées."""
import os
from datetime import date, timedelta
from typing import Literal

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from linkedin import PageInvalide, analyser_url
from scraper import Scraper

app = FastAPI(title="Offres d'emploi LinkedIn")
scraper = Scraper(os.environ.get("STATE_DIR", "/state"))


class Config(BaseModel):
    pages: list[str] = Field(max_length=50)
    intervalle_minutes: int = Field(ge=5, le=1440)
    max_offres: int = Field(ge=1, le=50)
    completer: bool


@app.get("/")
def accueil():
    return FileResponse("static/index.html")


@app.get("/api/etat")
def etat():
    return scraper.etat()


@app.put("/api/config")
def enregistrer(config: Config):
    pages, erreurs = {}, []
    for numero, ligne in enumerate(config.pages, 1):
        if not ligne.strip():
            continue
        try:
            pages[analyser_url(ligne).url] = None  # dict : ordre gardé, doublons retirés
        except PageInvalide as e:
            erreurs.append({"ligne": numero, "message": str(e)})
    if erreurs:
        raise HTTPException(422, {"lignes": erreurs})
    valeurs = config.model_dump() | {"pages": list(pages)}
    if not pages:
        valeurs["actif"] = False
    scraper.configurer(**valeurs)
    return scraper.etat()


@app.post("/api/demarrer")
def demarrer():
    if not scraper.config["pages"]:
        raise HTTPException(409, "Ajoutez au moins une page avant de démarrer la lecture.")
    scraper.configurer(actif=True)
    return scraper.etat()


@app.post("/api/arreter")
def arreter():
    scraper.configurer(actif=False)
    return scraper.etat()


ABSENT = "_absent"  # valeur du filtre « Non précisé »
TRIS = {
    "recentes": [{"recu_le": "desc"}],
    "date_limite": [{"date_limite": {"order": "asc", "missing": "_last"}}, {"recu_le": "desc"}],
    "date_limite_desc": [{"date_limite": {"order": "desc", "missing": "_last"}}, {"recu_le": "desc"}],
    "ville": [{"ville": {"order": "asc", "missing": "_last"}}, {"recu_le": "desc"}],
    "contrat": [{"type_contrat": {"order": "asc", "missing": "_last"}}, {"recu_le": "desc"}],
    "mode": [{"mode_travail": {"order": "desc", "missing": "_last"}}, {"recu_le": "desc"}],  # Télétravail, Sur site, Hybride
}


def _elastic(chemin: str, corps: dict, params: dict | None = None, echec="") -> dict:
    try:
        r = requests.post(f"{os.environ['ES_URL']}/{chemin}", params=params, json=corps, timeout=60)
        r.raise_for_status()
        return r.json()
    except requests.RequestException:
        raise HTTPException(503, f"{echec}Elasticsearch ne répond pas. Vérifiez avec : docker compose ps") from None


def construire_filtre(aujourdhui: date, categorie=None, ville=None, contrat=None, mode=None, echeance=None, masquer_depassees=False) -> dict:
    garder, exclure = [], []
    for champ, valeur in (("categorie", categorie), ("ville", ville), ("type_contrat", contrat), ("mode_travail", mode)):
        if valeur == ABSENT:
            exclure.append({"exists": {"field": champ}})
        elif valeur:
            garder.append({"term": {champ: valeur}})
    if echeance == ABSENT:
        exclure.append({"exists": {"field": "date_limite"}})
    elif echeance:
        fin = aujourdhui + timedelta(days=int(echeance))
        garder.append({"range": {"date_limite": {"gte": aujourdhui.isoformat(), "lte": fin.isoformat()}}})
    if masquer_depassees:
        # Une offre sans date limite reste visible : on ne sait pas si elle est dépassée.
        exclure += [{"range": {"date_limite": {"lt": aujourdhui.isoformat()}}}, {"term": {"cloturee": True}}]
    return {"bool": {"filter": garder, "must_not": exclure}}


@app.get("/api/offres")
def offres(
    aujourdhui: date,  # donnée par le navigateur : le conteneur est en UTC
    categorie: Literal["", "IT", "Non IT"] = "",
    ville: str = "", contrat: str = "", mode: str = "",
    echeance: Literal["", "7", "30", "_absent"] = "",
    masquer_depassees: bool = False,
    tri: str = "recentes",
):
    """Offres de chaque domaine après filtre et tri (50 au plus par domaine), et valeurs proposées par les filtres."""
    if tri not in TRIS:
        raise HTTPException(422, "Tri inconnu.")
    filtre = construire_filtre(aujourdhui, categorie, ville, contrat, mode, echeance, masquer_depassees)
    valeurs = {nom: {"terms": {"field": champ, "size": 200, "order": {"_key": "asc"}}}
               for nom, champ in (("villes", "ville"), ("contrats", "type_contrat"), ("modes", "mode_travail"))}
    aggs = _elastic(f"{os.environ['ES_INDEX']}/_search", {"size": 0, "track_total_hits": True, "aggs": {
        **valeurs,  # calculées sur toute la base, sinon un filtre ferait disparaître les autres choix
        "filtrees": {"filter": filtre, "aggs": {"domaines": {"terms": {"field": "domaine", "size": 10}, "aggs": {"dernieres": {"top_hits": {
            "size": 50, "sort": TRIS[tri], "_source": {"excludes": ["texte", "mots_trouves", "page", "accord"]},
        }}}}}},
    }})
    rep = aggs["aggregations"]
    return {
        "total": aggs["hits"]["total"]["value"],
        "retenues": rep["filtrees"]["doc_count"],
        "choix": {nom: [b["key"] for b in rep[nom]["buckets"]] for nom in valeurs},
        "domaines": {b["key"]: {"total": b["doc_count"], "offres": [{"id": h["_id"], **h["_source"]} for h in b["dernieres"]["hits"]["hits"]]}
                     for b in rep["filtrees"]["domaines"]["buckets"]},
    }


@app.delete("/api/offres")
def vider():
    """Supprime les offres et les comptes par fenêtre d'Elasticsearch. La liste des pages et les réglages sont gardés."""
    supprimees = [
        _elastic(f"{index}/_delete_by_query", {"query": {"match_all": {}}}, {"conflicts": "proceed", "refresh": "true"},
                 "La base n'a pas été entièrement vidée : ")["deleted"]
        for index in (os.environ["ES_INDEX"], os.environ["ES_INDEX_FENETRES"])
    ]
    scraper.oublier()
    return {"supprimees": supprimees[0]}
