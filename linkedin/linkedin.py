"""Lecture des pages publiques LinkedIn : reconnaissance des URL, requêtes, extraction HTML.

Aucune connexion, aucun contournement : si LinkedIn refuse (429, 999, page de connexion),
on lève `Bloque` et l'appelant s'arrête.
"""
import re
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from urllib.parse import parse_qsl, unquote, urlsplit

import requests
from bs4 import BeautifulSoup

RACINE = "https://www.linkedin.com"
RECHERCHE = f"{RACINE}/jobs-guest/jobs/api/seeMoreJobPostings/search"
DETAIL = f"{RACINE}/jobs-guest/jobs/api/jobPosting"
MONDE = "92000000"  # sans zone, LinkedIn limite la recherche au pays du visiteur
PAUSE_SECONDES = 20
OFFRES_MAX_PAGE = 300  # garde-fou pour « toutes les offres » d'une organisation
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
    if chemin[0] in ("company", "showcase", "school") and len(chemin) > 1 and re.fullmatch(r"[\w\-.&']+", chemin[1]):
        return Page(f"{RACINE}/{chemin[0]}/{chemin[1]}", "entreprise", chemin[1])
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
    if chemin[0] in ("posts", "feed", "pulse"):
        raise PageInvalide("c'est un post seul : collez l'adresse de la page qui l'a publié (linkedin.com/company/…)")
    if chemin[0] in ("in", "groups"):
        raise PageInvalide("les profils et les groupes ne sont visibles qu'une fois connecté : collez une page d'entreprise ou d'école")
    raise PageInvalide("type de page non pris en charge (page d'entreprise ou d'école, ou recherche d'offres attendue)")


class Client:
    def __init__(self, attendre=time.sleep):
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "offres-emploi-projet-etudiant/1.0", "Accept-Language": "fr,en;q=0.8"})
        self.attendre = attendre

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

    def annonces(self, page: Page, maximum: int, annee: int, debut: int = 0):
        """Produit les annonces d'une page par lots, pour qu'un blocage ne fasse perdre que la suite.

        Page d'organisation : ses posts publics, puis toutes ses offres d'emploi (sans `maximum`),
        à partir de la position `debut` si une lecture précédente a été interrompue.
        """
        if page.type == "offre":
            yield [{"id": page.params["id"], "url": page.url, **self.detail(page.params["id"])}]
            return
        if page.type == "liste":
            yield extraire_cartes(self._get(page.url))[:maximum]
            return
        params = dict(page.params)
        if page.type == "entreprise":
            html = self._get(page.url)
            yield extraire_posts(html)
            ids = re.findall(r"urn:li:organization:(\d+)", html)
            if not ids:
                raise LookupError("posts lus, mais identifiant de la page introuvable pour lire ses offres d'emploi")
            params["f_C"] = Counter(ids).most_common(1)[0][0]
            maximum = OFFRES_MAX_PAGE
        if "location" not in params:
            params.setdefault("geoId", MONDE)
        vues: set[str] = set()
        while debut + len(vues) < maximum:
            cartes = extraire_cartes(self._get(RECHERCHE, {**params, "sortBy": "DD", "start": debut + len(vues)}))
            nouvelles = [c for c in cartes if c["id"] not in vues][: maximum - debut - len(vues)]
            if not nouvelles:
                return
            vues.update(c["id"] for c in nouvelles)
            yield nouvelles
            # Tri par date : une fois l'année dépassée, la suite est plus ancienne.
            if all((c["date_publication"] or "9999") < str(annee) for c in nouvelles):
                return

    def detail(self, ident: str) -> dict:
        return extraire_detail(self._get(f"{DETAIL}/{ident}"))


def _texte(noeud) -> str | None:
    return " ".join(noeud.get_text(" ").split()) if noeud else None


def _paragraphes(noeud) -> str | None:
    """Comme `_texte`, mais garde les retours à la ligne, utiles pour repérer les rubriques."""
    if not noeud:
        return None
    for saut in noeud.select("br, p, li"):
        saut.append("\n") if saut.name != "br" else saut.replace_with("\n")
    lignes = (" ".join(l.split()) for l in noeud.get_text("").splitlines())
    return "\n".join(l for l in lignes if l) or None


# Un post est une annonce s'il contient un indice fort, ou deux indices faibles différents.
_FORTS = re.compile(r"recrut|\bhiring\b|offres? d.emploi|offres? de stage|postes? (?:à|a) pourvoir|appel (?:à|a) candidature|candidatures?\b"
                    r"|\bpostule|\bpfe\b|job (?:opening|offer|opportunit)|open positions?|vacanc|apply (?:now|here|by|before)|\bcdi\b|\bcdd\b"
                    r"|stellenangebot|wir suchen|bewirb", re.I)
_FAIBLES = re.compile(r"\bstages?\b|\bstagiaires?\b|\binternships?\b|\balternance\b|rejoignez|join (?:us|our)|\bcv\b|\bapply\b|\bemplois?\b"
                      r"|\bcareers?\b|\bcarrières?\b|\bprofils?\b|\bjobs?\b|\bkarriere\b|\bpraktikum\b", re.I)


def est_annonce(texte: str) -> bool:
    return bool(_FORTS.search(texte)) or len({m.lower().rstrip("s") for m in _FAIBLES.findall(texte)}) >= 2


def extraire_posts(html: str) -> list[dict]:
    """Posts visibles sans connexion (LinkedIn en affiche une dizaine). `annonce` dit si c'est un recrutement."""
    page = BeautifulSoup(html, "html.parser")
    organisation = _texte(page.select_one("h1"))
    posts = []
    for article in page.select("article[data-activity-urn]"):
        if article.find_parent("article", attrs={"data-activity-urn": True}):
            continue  # post repartagé : son texte est lu avec celui qui le partage
        ident = article["data-activity-urn"].rsplit(":", 1)[-1]
        texte = "\n".join(filter(None, (_paragraphes(n) for n in article.select(".attributed-text-segment-list__content"))))
        if not ident.isdigit() or not texte:
            continue
        # Les 22 bits de droite mis à part, l'identifiant est l'heure de publication en millisecondes.
        publie = datetime.fromtimestamp((int(ident) >> 22) / 1000, timezone.utc).date()
        titre = texte.split("\n", 1)[0]
        posts.append({
            "id": f"post-{ident}", "titre": titre if len(titre) <= 140 else titre[:139].rsplit(" ", 1)[0] + "…",
            "url": f"{RACINE}/feed/update/urn:li:activity:{ident}", "entreprise": organisation, "lieu": None,
            "date_publication": publie.isoformat(), "description": texte, "annonce": est_annonce(texte),
        })
    return posts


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


_UNITES = {"day": 1, "jour": 1, "week": 7, "semaine": 7, "month": 30, "mois": 30, "year": 365, "an": 365}


def date_relative(texte: str | None, aujourdhui: date | None = None) -> str | None:
    """« il y a 2 mois » -> date approximative, seule indication donnée par la page d'une offre."""
    aujourdhui = aujourdhui or date.today()
    if not texte:
        return None
    if re.search(r"minute|hour|heure|just now|instant|second", texte, re.I):
        return aujourdhui.isoformat()
    m = re.search(r"(\d+)\s*(day|jour|week|semaine|month|mois|year|an)", texte, re.I)
    return (aujourdhui - timedelta(days=int(m[1]) * _UNITES[m[2].lower()])).isoformat() if m else None


def extraire_detail(html: str) -> dict:
    page = BeautifulSoup(html, "html.parser")
    criteres = [_texte(n) for n in page.select(".description__job-criteria-text")]
    champs = {
        "titre": _texte(page.select_one(".topcard__title")),
        "entreprise": _texte(page.select_one(".topcard__org-name-link")),
        "lieu": _texte(page.select_one(".topcard__flavor--bullet")),
        "description": _paragraphes(page.select_one(".show-more-less-html__markup")),
        "date_publication": date_relative(_texte(page.select_one(".posted-time-ago__text"))),
        # Les rubriques changent d'ordre et de langue : on reconnaît la valeur, pas le libellé.
        "type_emploi": next((c for c in criteres if c and _EMPLOI.fullmatch(c)), None),
        "cloturee": bool(page.select_one("[class*='closed-job']")) or bool(_CLOTUREE.search(page.get_text(" "))),
    }
    return {k: v for k, v in champs.items() if v is not None}


_EMPLOI = re.compile(r"full-time|part-time|contract|temporary|internship|temps plein|temps partiel|contrat|temporaire|stage", re.I)
_CLOTUREE = re.compile(r"no longer accepting applications|n.accepte plus de candidatures", re.I)
