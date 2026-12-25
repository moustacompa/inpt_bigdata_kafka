"""Tests hors ligne (aucune requête vers LinkedIn) :
docker compose run --rm --no-deps linkedin python -m unittest -v
"""
import tempfile
import time
import unittest
from datetime import date

from linkedin import (
    Bloque, Client, PageInvalide, analyser_url, date_relative, extraire_cartes, extraire_detail, extraire_posts,
)
from scraper import Scraper

CARTE = """<li><div class="base-card" data-entity-urn="urn:li:jobPosting:{id}">
<h3 class="base-search-card__title"> Data Engineer {id} </h3>
<h4 class="base-search-card__subtitle"><a href="#">ACME</a></h4>
<span class="job-search-card__location">Rabat, Morocco</span>
<time datetime="2026-12-01">3 weeks ago</time></div></li>"""


class Urls(unittest.TestCase):
    def test_types_reconnus(self):
        cas = {
            "https://www.linkedin.com/jobs/search/?keywords=devops&currentJobId=1": "recherche",
            "ma.linkedin.com/company/ocp-group/jobs/": "entreprise",
            "https://www.linkedin.com/jobs/view/data-engineer-at-x-4491297947?position=1": "offre",
            "https://ma.linkedin.com/jobs/data-engineer-jobs": "liste",
            "https://www.linkedin.com/school/inpt/posts/?feedView=all": "entreprise",
        }
        for url, attendu in cas.items():
            with self.subTest(url):
                page = analyser_url(url)
                self.assertEqual(page.type, attendu)
                self.assertEqual(analyser_url(page.url), page)  # stable après enregistrement

    def test_refus(self):
        for url in ("https://evil.com/jobs/search?keywords=a", "https://linkedin.com.evil.com/company/a",
                    "https://evil.com@10.0.0.1/company/a", "ftp://linkedin.com/company/a", "https://[/",
                    "https://www.linkedin.com/feed/", "https://www.linkedin.com/posts/acme_x-activity-7540826648733011968-r4fq",
                    "https://www.linkedin.com/in/quelquun", "https://www.linkedin.com/jobs/search/", "https://www.linkedin.com"):
            with self.subTest(url), self.assertRaises(PageInvalide):
                analyser_url(url)


class Extraction(unittest.TestCase):
    def test_carte(self):
        self.assertEqual(extraire_cartes(CARTE.format(id=4491297947)), [{
            "id": "4491297947", "titre": "Data Engineer 4491297947", "url": "https://www.linkedin.com/jobs/view/4491297947",
            "entreprise": "ACME", "lieu": "Rabat, Morocco", "date_publication": "2026-12-01"}])

    def test_detail(self):
        html = '<h2 class="topcard__title">SRE</h2><div class="show-more-less-html__markup">Kubernetes<br>AWS</div>'
        self.assertEqual(extraire_detail(html), {"titre": "SRE", "description": "Kubernetes\nAWS", "cloturee": False})


    def test_posts(self):
        html = """<h1>ACME</h1>
        <article data-activity-urn="urn:li:activity:7540826648733011968"><p class="attributed-text-segment-list__content">Nous recrutons<br>CDI à Rabat</p>
          <article data-activity-urn="urn:li:activity:7488217210394652672"><p class="attributed-text-segment-list__content">Détails</p></article></article>
        <article data-activity-urn="urn:li:activity:7436697302066606080"><p class="attributed-text-segment-list__content">Happy new year</p></article>"""
        a, b = extraire_posts(html)
        self.assertEqual((a["titre"], a["description"], a["annonce"]), ("Nous recrutons", "Nous recrutons\nCDI à Rabat\nDétails", True))
        self.assertEqual((a["date_publication"], a["entreprise"]), ("2026-12-21", "ACME"))
        self.assertFalse(b["annonce"])

    def test_dates_relatives(self):
        for texte, attendu in {"2 months ago": "2026-10-23", "il y a 3 semaines": "2026-12-01", "5 hours ago": "2026-12-22", "": None}.items():
            self.assertEqual(date_relative(texte, date(2026, 12, 22)), attendu)


class FauxClient:
    def __init__(self, blocage_au_detail=None, annee=2026):
        self.details, self.blocage, self.annee = 0, blocage_au_detail, annee

    def annonces(self, page, maximum, annee, debut=0):
        offres = extraire_cartes("".join(CARTE.format(id=1000000 + i) for i in range(3)))
        yield [o | {"date_publication": f"{self.annee}-12-01"} for o in offres]
        yield [{"id": "post-1", "titre": "Bonne année", "date_publication": "2026-01-01", "description": "x", "annonce": False}]

    def detail(self, ident):
        self.details += 1
        if self.details == self.blocage:
            raise Bloque("LinkedIn refuse l'accès (code 429)")
        return {"description": "Spark", "date_publication": "2026-01-01"}


class FauxHttp(Client):
    """Répond à partir d'un dictionnaire {start: html} et note les requêtes."""
    def __init__(self, listes):
        super().__init__(attendre=lambda s: None)
        self.listes, self.demandes, self.blocage = listes, [], None

    def _get(self, url, params=None):
        self.demandes.append(params)
        if len(self.demandes) == self.blocage:
            raise Bloque("LinkedIn refuse l'accès (code 429)")
        return "<h1>ACME</h1> urn:li:organization:42" if params is None else self.listes.get(params["start"], "")


class Lecture(unittest.TestCase):
    URL = "https://www.linkedin.com/company/acme"

    def scraper(self, dossier, client, **config):
        s = Scraper(dossier, demarrer=False)
        s.config |= {"pages": [self.URL], "actif": True, **config}
        s._client, s.envoyees = client, []
        s._envoyer = s.envoyees.append
        return s

    def test_page_lit_toutes_ses_offres_jusqu_a_l_annee_precedente(self):
        lot = lambda debut, jour: "".join(CARTE.format(id=debut + i).replace("2026-12-01", jour) for i in range(10))
        client = FauxHttp({0: lot(2000000, "2026-12-01"), 10: lot(3000000, "2026-02-01"), 20: lot(4000000, "2025-12-01"), 30: lot(5000000, "2025-01-01")})
        lots = list(client.annonces(analyser_url(self.URL), 5, 2026))
        self.assertEqual([len(l) for l in lots], [0, 10, 10, 10])
        self.assertEqual(client.demandes[1]["f_C"], "42")

    def test_lecture_bloquee_reprend_ou_elle_s_est_arretee(self):
        lot = lambda debut: "".join(CARTE.format(id=debut + i) for i in range(10))
        listes = {0: lot(2000000), 10: lot(3000000), 20: lot(4000000)}
        with tempfile.TemporaryDirectory() as d:
            client = FauxHttp(listes)
            client.blocage = 4  # page, offres 0-9, offres 10-19, puis refus
            s = self.scraper(d, client, completer=False)
            with self.assertRaises(Bloque):
                s._cycle()
            self.assertEqual(len(s.envoyees), 20)
            suite = self.scraper(d, FauxHttp(listes), completer=False)
            suite._cycle()
            self.assertEqual([p["start"] for p in suite._client.demandes[1:]], [20, 30])
            self.assertEqual(len(suite.envoyees), 10)
            # Tout est lu : les cycles suivants s'arrêtent à la première série déjà connue.
            suite._client.demandes.clear()
            suite._cycle()
            self.assertEqual([p["start"] for p in suite._client.demandes[1:]], [0])

    def test_offre_envoyee_puis_completee_une_seule_fois(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient())
            s._cycle()
            s._cycle()
            self.assertEqual(len(s.envoyees), 6)  # 3 annonces, puis leurs 3 versions complétées
            self.assertEqual(s.envoyees[3]["description"], "Spark")
            self.assertEqual(s.envoyees[3]["date_publication"], "2026-12-01")
            self.assertEqual(s.envoyees[0]["id"], s.envoyees[3]["id"])
            relance = self.scraper(d, FauxClient())
            relance._cycle()
            self.assertEqual(relance.envoyees, [])

    def test_autre_annee_ignoree(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient(annee=2025))
            s._cycle()
            self.assertEqual(s.envoyees, [])
            self.assertEqual(s.etats[self.URL]["hors_annee"], 3)

    def test_blocage_garde_les_offres_et_reprend_ensuite(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient(blocage_au_detail=2))
            with self.assertRaises(Bloque):
                s._cycle()
            self.assertEqual((len(s.envoyees), s._client.details, len(s.a_completer)), (4, 2, 2))
            relance = self.scraper(d, FauxClient())  # les offres à compléter survivent à un redémarrage
            relance._cycle()
            self.assertEqual((len(relance.envoyees), len(relance.a_completer)), (2, 0))

    def test_vider_fait_revenir_les_offres(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient(), completer=False)
            s._cycle()
            s.oublier()
            s._cycle()
            self.assertEqual(len(s.envoyees), 6)

    def test_redemarrer_n_annule_pas_la_pause(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient())
            s._ecrire("config.json", s.config)
            s._ecrire("blocage.json", time.time() + 600)
            relance = Scraper(d)
            relance._client = None  # toute lecture échouerait
            relance.configurer(actif=False)
            self.assertIsNotNone(relance.etat()["bloque_jusqua"])  # le compteur s'affiche même à l'arrêt
            relance.configurer(actif=True)
            time.sleep(0.3)
            self.assertGreater(relance.etat()["prochain"], time.time() + 500)
            self.assertEqual((relance.etats, relance.message), ({}, None))


if __name__ == "__main__":
    unittest.main()
