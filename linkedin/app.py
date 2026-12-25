"""Interface web : liste des pages LinkedIn à lire, marche/arrêt, offres classées."""
import os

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


@app.get("/api/offres")
def offres():
    """Dernières offres de chaque domaine et nombre total, lus dans Elasticsearch."""
    requete = {"size": 0, "aggs": {"domaines": {"terms": {"field": "domaine", "size": 10}, "aggs": {"dernieres": {"top_hits": {
        "size": 50, "sort": [{"recu_le": "desc"}],
        "_source": {"excludes": ["texte", "mots_trouves", "page", "accord"]},
    }}}}}}
    try:
        r = requests.post(f"{os.environ['ES_URL']}/{os.environ['ES_INDEX']}/_search", json=requete, timeout=10)
        r.raise_for_status()
    except requests.RequestException:
        raise HTTPException(503, "Elasticsearch ne répond pas. Vérifiez avec : docker compose ps") from None
    return {b["key"]: {"total": b["doc_count"], "offres": [{"id": h["_id"], **h["_source"]} for h in b["dernieres"]["hits"]["hits"]]}
            for b in r.json()["aggregations"]["domaines"]["buckets"]}


@app.delete("/api/offres")
def vider():
    """Supprime toutes les offres d'Elasticsearch. La liste des pages et les réglages sont gardés."""
    try:
        r = requests.post(f"{os.environ['ES_URL']}/{os.environ['ES_INDEX']}/_delete_by_query",
                          params={"conflicts": "proceed", "refresh": "true"}, json={"query": {"match_all": {}}}, timeout=60)
        r.raise_for_status()
    except requests.RequestException:
        raise HTTPException(503, "La base n'a pas été vidée : Elasticsearch ne répond pas.") from None
    scraper.oublier()
    return {"supprimees": r.json()["deleted"]}
