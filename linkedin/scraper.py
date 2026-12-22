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

DEFAUT = {"pages": [], "intervalle_minutes": 10, "max_offres": 10, "lire_descriptions": False, "actif": False}
VUES_MAX = 20_000


class Arret(Exception):
    pass


class Scraper:
    def __init__(self, dossier="/state", demarrer=True):
        self.dossier = Path(dossier)
        self.config = DEFAUT | self._lire("config.json", {})
        self.vues: dict[str, None] = dict.fromkeys(self._lire("offres_vues.json", []))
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

    def etat(self) -> dict:
        pages = []
        for url in self.config["pages"]:
            page = analyser_url(url)
            pages.append({"url": url, "type": page.type, "nom": page.nom, "lecture": self.en_cours == url,
                          **self.etats.get(url, {})})
        return {**self.config, "pages": pages, "prochain": self.prochain, "message": self.message,
                "en_cours": self.en_cours is not None}

    # --- boucle ---

    def _boucle(self):
        while True:
            if not self.config["actif"]:
                self.prochain = None
                self._reveil.wait()
                self._reveil.clear()
                continue
            self._reveil.clear()
            reste = self.bloque_jusqua - time.time()
            if reste > 0:
                self.prochain = self.bloque_jusqua
                self.message = self.message or "LinkedIn a refusé l'accès récemment. La lecture reprendra après la pause."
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
                self.message = f"{e}. Lecture suspendue {attente // 60} minutes."
                log.warning(self.message)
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
            etat = {"trouvees": 0, "envoyees": 0, "erreur": None}
            try:
                self._lire_page(analyser_url(url), url, etat)
            except Bloque as e:
                etat["erreur"] = str(e)
                raise
            except (LookupError, OSError) as e:  # OSError couvre les erreurs de requests
                etat["erreur"] = str(e)
                log.warning("%s : %s", url, e)
            finally:
                self.etats[url] = etat | {"lue_le": time.time()}
        self.en_cours = None

    def _lire_page(self, page: Page, url: str, etat: dict):
        offres = self._client.offres(page, self.config["max_offres"])
        etat["trouvees"] = len(offres)
        blocage = None
        for offre in offres:
            if offre["id"] in self.vues:
                continue
            if blocage is None and (self.config["lire_descriptions"] or page.type == "offre"):
                try:
                    offre |= self._client.detail(offre["id"])
                except LookupError:
                    pass  # offre retirée entre-temps : on garde ce que donnait la liste
                except Bloque as e:
                    blocage = e  # plus aucune requête, mais les offres déjà listées sont envoyées
            if not offre.get("titre"):
                continue
            self._envoyer({**offre, "id": f"linkedin-{offre['id']}", "source": "linkedin", "page": page.nom})
            self._marquer_vue(offre["id"])
            etat["envoyees"] += 1
            self.etats[url] = dict(etat)
        if blocage:
            raise blocage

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

    def _marquer_vue(self, ident):
        self.vues[ident] = None
        while len(self.vues) > VUES_MAX:
            del self.vues[next(iter(self.vues))]
        self._ecrire("offres_vues.json", list(self.vues))

    def _lire(self, nom, defaut):
        chemin = self.dossier / nom
        return json.loads(chemin.read_text("utf-8")) if chemin.exists() else defaut

    def _ecrire(self, nom, contenu):
        temporaire = self.dossier / f"{nom}.tmp"
        temporaire.write_text(json.dumps(contenu, ensure_ascii=False), "utf-8")
        temporaire.replace(self.dossier / nom)
