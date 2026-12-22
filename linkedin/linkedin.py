"""Lecture des pages publiques LinkedIn : reconnaissance des URL, requêtes, extraction HTML.

Aucune connexion, aucun contournement : si LinkedIn refuse (429, 999, page de connexion),
on lève `Bloque` et l'appelant s'arrête.
"""
import re
import time
from collections import Counter
from dataclasses import dataclass, field
from urllib.parse import parse_qsl, unquote, urlsplit

import requests
from bs4 import BeautifulSoup

RACINE = "https://www.linkedin.com"
RECHERCHE = f"{RACINE}/jobs-guest/jobs/api/seeMoreJobPostings/search"
DETAIL = f"{RACINE}/jobs-guest/jobs/api/jobPosting"
MONDE = "92000000"  # sans zone, LinkedIn limite la recherche au pays du visiteur
PAUSE_SECONDES = 10
TAILLE_MAX = 3_000_000


class PageInvalide(ValueError):
    pass


class Bloque(RuntimeError):
    pass


@dataclass
class Page:
    url: str
    type: str  # recherche | liste | entreprise | offre
    nom: str
    params: dict = field(default_factory=dict)


def analyser_url(ligne: str) -> Page:
    """Reconnaît une URL LinkedIn. Lève PageInvalide avec un message destiné à l'utilisateur."""
    url = ligne.strip()
    if "://" not in url:
        url = "https://" + url
    try:
        morceaux = urlsplit(url)
        hote = (morceaux.hostname or "").lower()
    except ValueError:
        raise PageInvalide("adresse illisible") from None
    if morceaux.scheme not in ("http", "https") or not (hote == "linkedin.com" or hote.endswith(".linkedin.com")):
        raise PageInvalide("ce n'est pas une adresse linkedin.com")

    chemin = unquote(morceaux.path).strip("/").split("/")
    # L'URL demandée est toujours reconstruite sur www.linkedin.com.
    if chemin[0] == "company" and len(chemin) > 1 and re.fullmatch(r"[\w\-.&']+", chemin[1]):
        return Page(f"{RACINE}/company/{chemin[1]}", "entreprise", chemin[1])
    if chemin[:2] == ["jobs", "view"] and len(chemin) > 2:
        ident = re.search(r"(\d{6,})$", chemin[2])
        if ident:
            return Page(f"{RACINE}/jobs/view/{ident[1]}", "offre", f"Offre {ident[1]}", {"id": ident[1]})
    if chemin[:2] == ["jobs", "search"] or chemin[:2] == ["jobs", "search-results"]:
        params = {k: v for k, v in parse_qsl(morceaux.query)
                  if k in ("keywords", "location", "geoId", "distance") or k.startswith("f_")}
        if not params:
            raise PageInvalide("la recherche ne contient aucun critère (mot-clé, lieu…)")
        nom = ", ".join(v for v in (params.get("keywords"), params.get("location")) if v) or "Recherche filtrée"
        return Page(url, "recherche", nom, params)
    if chemin[0] == "jobs" and len(chemin) == 2 and re.fullmatch(r"[\w\-+.]+", chemin[1]):
        return Page(f"{RACINE}/jobs/{chemin[1]}", "liste", chemin[1].replace("-", " "))
    raise PageInvalide("type de page non pris en charge (recherche d'offres, entreprise ou offre attendue)")


class Client:
    def __init__(self, attendre=time.sleep):
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "offres-emploi-projet-etudiant/1.0", "Accept-Language": "fr,en;q=0.8"})
        self.attendre = attendre
        self.organisations: dict[str, str] = {}

    def _get(self, url, params=None) -> str:
        self.attendre(PAUSE_SECONDES)
        r = self.session.get(url, params=params, timeout=20)
        chemin = urlsplit(r.url).path
        if r.status_code in (401, 403, 429, 999) or chemin.startswith(("/authwall", "/login", "/uas/", "/checkpoint")):
            raise Bloque(f"LinkedIn refuse l'accès (code {r.status_code})")
        if r.status_code == 404:
            raise LookupError("page introuvable sur LinkedIn")
        r.raise_for_status()
        return r.text[:TAILLE_MAX]

    def offres(self, page: Page, maximum: int) -> list[dict]:
        """Offres d'une page, au plus `maximum`, sans leur description."""
        if page.type == "offre":
            return [{"id": page.params["id"], "url": page.url}]
        if page.type == "liste":
            return extraire_cartes(self._get(page.url))[:maximum]
        params = dict(page.params)
        if page.type == "entreprise":
            params["f_C"] = self._organisation(page)
        if "location" not in params:
            params.setdefault("geoId", MONDE)
        trouvees: dict[str, dict] = {}
        while len(trouvees) < maximum:
            cartes = extraire_cartes(self._get(RECHERCHE, {**params, "sortBy": "DD", "start": len(trouvees)}))
            nouvelles = {c["id"]: c for c in cartes if c["id"] not in trouvees}
            if not nouvelles:
                break
            trouvees |= nouvelles
        return list(trouvees.values())[:maximum]

    def detail(self, ident: str) -> dict:
        return extraire_detail(self._get(f"{DETAIL}/{ident}"))

    def _organisation(self, page: Page) -> str:
        if page.url not in self.organisations:
            ids = re.findall(r"urn:li:organization:(\d+)", self._get(page.url))
            if not ids:
                raise LookupError("identifiant de l'entreprise introuvable sur sa page publique")
            self.organisations[page.url] = Counter(ids).most_common(1)[0][0]
        return self.organisations[page.url]


def _texte(noeud) -> str | None:
    return " ".join(noeud.get_text(" ").split()) if noeud else None


def extraire_cartes(html: str) -> list[dict]:
    cartes = []
    for carte in BeautifulSoup(html, "html.parser").select("[data-entity-urn*='jobPosting:']"):
        ident = carte["data-entity-urn"].rsplit(":", 1)[-1]
        titre = _texte(carte.select_one(".base-search-card__title"))
        if not ident.isdigit() or not titre:
            continue
        date = carte.select_one("time[datetime]")
        cartes.append({
            "id": ident, "titre": titre, "url": f"{RACINE}/jobs/view/{ident}",
            "entreprise": _texte(carte.select_one(".base-search-card__subtitle")),
            "lieu": _texte(carte.select_one(".job-search-card__location")),
            "date_publication": date["datetime"] if date else None,
        })
    return cartes


def extraire_detail(html: str) -> dict:
    page = BeautifulSoup(html, "html.parser")
    champs = {
        "titre": _texte(page.select_one(".topcard__title")),
        "entreprise": _texte(page.select_one(".topcard__org-name-link")),
        "lieu": _texte(page.select_one(".topcard__flavor--bullet")),
        "description": _texte(page.select_one(".show-more-less-html__markup")),
    }
    return {k: v for k, v in champs.items() if v}
