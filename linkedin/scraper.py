"""Boucle de lecture : pages suivies -> offres nouvelles -> topic Kafka."""
import json
import logging
import os
import threading
import time
from pathlib import Path

from kafka import KafkaProducer

from linkedin import Bloque, Client, Page, analyser_url

log = logging.getLogger("uvicorn.error")

DEFAUT = {"pages": [], "intervalle_minutes": 10, "max_offres": 10, "completer": True, "actif": False}
VUES_MAX = 20_000
DETAILS_PAR_LECTURE = 10  # LinkedIn bloque vite sur le détail des offres
ANNEE = int(os.environ.get("ANNEE_PUBLICATION", "2026"))


class Arret(Exception):
    pass


class Scraper:
    def __init__(self, dossier="/state", demarrer=True):
        self.dossier = Path(dossier)
        enregistree = self._lire("config.json", {})
        self.config = {cle: enregistree.get(cle, defaut) for cle, defaut in DEFAUT.items()}
        self.vues: dict[str, None] = dict.fromkeys(self._lire("offres_vues.json", []))
        self.a_completer: dict[str, dict] = self._lire("a_completer.json", {})
        # Position atteinte dans les offres de chaque page d'organisation, ou "fin" une fois tout parcouru.
        self.reprises: dict[str, int | str] = self._lire("reprises.json", {})
        # Conservé sur disque : ni « Arrêter » ni un redémarrage n'annulent une pause demandée par LinkedIn.
        self.bloque_jusqua: float = self._lire("blocage.json", 0)
        self.etats: dict[str, dict] = {}
        self.en_cours: str | None = None
        self.prochain: float | None = None
        self.message: str | None = None
        self._verrou = threading.Lock()
        self._reveil = threading.Event()
        self._client = Client(attendre=self._attendre)
        self._producteur = None
        if demarrer:
            threading.Thread(target=self._boucle, daemon=True).start()

    # --- commandes de l'interface ---

    def configurer(self, **valeurs):
        with self._verrou:
            self.config = self.config | valeurs
            self._ecrire("config.json", self.config)
        self.etats = {u: e for u, e in self.etats.items() if u in self.config["pages"]}
        self._reveil.set()

    def oublier(self):
        """Après la suppression des offres : elles redeviennent nouvelles. La pause de LinkedIn reste due."""
        with self._verrou:
            self.vues, self.a_completer, self.etats, self.reprises = {}, {}, {}, {}
            self._ecrire("offres_vues.json", [])
            self._ecrire("a_completer.json", {})
            self._ecrire("reprises.json", {})

    def etat(self) -> dict:
        pages = []
        for url in self.config["pages"]:
            page = analyser_url(url)
            pages.append({"url": url, "type": page.type, "nom": page.nom, "lecture": self.en_cours == url,
                          **self.etats.get(url, {})})
        maintenant = time.time()
        return {**self.config, "pages": pages, "message": self.message, "en_cours": self.en_cours is not None,
                "annee": ANNEE, "a_completer": len(self.a_completer),
                # `maintenant` permet au navigateur de compter juste, même si son horloge est décalée.
                "maintenant": maintenant, "prochain": self.prochain if self.config["actif"] else None,
                "bloque_jusqua": self.bloque_jusqua if self.bloque_jusqua > maintenant else None}

    # --- boucle ---

    def _boucle(self):
        while True:
            self._reveil.clear()
            if not self.config["actif"]:
                self.prochain = None
                self._reveil.wait()
                continue
            reste = self.bloque_jusqua - time.time()
            if reste > 0:
                self.prochain = self.bloque_jusqua
                self._reveil.wait(reste)
                continue
            self.prochain, self.message = None, None
            attente = self.config["intervalle_minutes"] * 60
            try:
                self._cycle()
            except Arret:
                continue
            except Bloque as e:
                attente = max(attente * 2, 1800)
                self.bloque_jusqua = time.time() + attente
                self._ecrire("blocage.json", self.bloque_jusqua)
                log.warning("%s. Pause de %d minutes.", e, attente // 60)
            except Exception as e:  # Kafka arrêté, par exemple : on réessaie au prochain cycle
                self.message = f"Lecture interrompue : {e}"
                log.exception("Cycle interrompu")
            finally:
                self.en_cours = None
            if self.config["actif"]:
                self.prochain = time.time() + attente
                self._reveil.wait(attente)

    def _cycle(self):
        for url in list(self.config["pages"]):
            self.en_cours = url
            etat = {"lues": 0, "posts": 0, "annonces": 0, "envoyees": 0, "hors_annee": 0, "erreur": None}
            try:
                self._lire_page(analyser_url(url), url, etat)
            except Bloque as e:
                etat["erreur"] = str(e)
                raise
            except Arret:
                etat["erreur"] = "Lecture arrêtée avant la fin de la page"
                raise
            except (LookupError, OSError) as e:  # OSError couvre les erreurs de requests
                etat["erreur"] = str(e)
                log.warning("%s : %s", url, e)
            finally:
                self.etats[url] = etat | {"lue_le": time.time()}
        if self.config["completer"]:
            self.en_cours = "details"
            self._completer()

    def _lire_page(self, page: Page, url: str, etat: dict):
        if page.type == "offre" and page.params["id"] in self.vues:
            return  # une offre seule ne change pas : inutile de la redemander
        suivre = page.type == "entreprise"
        reprise = self.reprises.get(url, 0) if suivre else 0
        parcourue = reprise == "fin"
        position = 0 if parcourue else reprise
        for lot in self._client.annonces(page, self.config["max_offres"], ANNEE, position):
            etat["lues"] += len(lot)
            offres = [o["id"] for o in lot if not o["id"].startswith("post-")]
            deja_vues = bool(offres) and all(i in self.vues for i in offres)
            for offre in lot:
                est_post = offre["id"].startswith("post-")
                etat["posts"] += est_post
                if not offre.pop("annonce", True) or not offre.get("titre"):
                    continue
                if (offre.get("date_publication") or "")[:4] != str(ANNEE):
                    etat["hors_annee"] += 1
                    self._marquer_vue(offre["id"])
                    continue
                etat["annonces"] += 1
                if offre["id"] in self.vues:
                    continue
                message = {**offre, "id": f"linkedin-{offre['id']}", "source": "linkedin", "page": page.nom}
                self._envoyer(message)
                self._marquer_vue(offre["id"], None if est_post or "description" in offre else message)
                etat["envoyees"] += 1
            self.etats[url] = dict(etat)
            if suivre and not parcourue:
                position += len(offres)
                self._noter_reprise(url, position)
            if parcourue and deja_vues:
                break  # tri par date : tout ce qui suit a déjà été lu
        if suivre:
            self._noter_reprise(url, "fin")

    def _noter_reprise(self, url, position):
        with self._verrou:
            self.reprises[url] = position
            self._ecrire("reprises.json", self.reprises)

    def _completer(self):
        """Lit le détail de quelques offres déjà envoyées, puis les renvoie : même id, donc mise à jour."""
        for ident in list(self.a_completer)[:DETAILS_PAR_LECTURE]:
            offre = self.a_completer.get(ident)
            if offre is None:
                continue
            try:
                detail = self._client.detail(ident)
            except LookupError:
                detail = {"cloturee": True}  # l'offre a été retirée de LinkedIn
            if ident not in self.a_completer:
                continue  # base vidée pendant la requête
            detail.pop("date_publication", None)  # la liste donne la date exacte, le détail une approximation
            self._envoyer(offre | detail | {"mise_a_jour": True})
            with self._verrou:
                self.a_completer.pop(ident, None)
                self._ecrire("a_completer.json", self.a_completer)

    def _envoyer(self, offre: dict):
        if self._producteur is None:
            self._producteur = KafkaProducer(
                bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"], acks="all",
                value_serializer=lambda o: json.dumps(o, ensure_ascii=False).encode("utf-8"),
            )
        self._producteur.send(os.environ["KAFKA_TOPIC"], offre, key=offre["id"].encode()).get(timeout=30)
        log.info("Envoyée à Kafka : %s", offre["titre"])

    def _attendre(self, secondes):
        """Pause entre deux requêtes, interrompue si l'utilisateur change la configuration."""
        if self._reveil.wait(secondes):
            raise Arret

    # --- fichiers ---

    def _marquer_vue(self, ident, a_completer=None):
        with self._verrou:
            self.vues[ident] = None
            while len(self.vues) > VUES_MAX:
                del self.vues[next(iter(self.vues))]
            self._ecrire("offres_vues.json", list(self.vues))
            if a_completer:
                self.a_completer[ident] = a_completer
                self._ecrire("a_completer.json", self.a_completer)

    def _lire(self, nom, defaut):
        chemin = self.dossier / nom
        return json.loads(chemin.read_text("utf-8")) if chemin.exists() else defaut

    def _ecrire(self, nom, contenu):
        temporaire = self.dossier / f"{nom}.tmp"
        temporaire.write_text(json.dumps(contenu, ensure_ascii=False), "utf-8")
        temporaire.replace(self.dossier / nom)
