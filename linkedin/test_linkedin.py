"""Tests hors ligne (aucune requête vers LinkedIn) :
docker compose run --rm --no-deps linkedin python -m unittest -v
"""
import tempfile
import time
import unittest

from linkedin import Bloque, PageInvalide, analyser_url, extraire_cartes, extraire_detail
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
        }
        for url, attendu in cas.items():
            with self.subTest(url):
                page = analyser_url(url)
                self.assertEqual(page.type, attendu)
                self.assertEqual(analyser_url(page.url), page)  # stable après enregistrement

    def test_refus(self):
        for url in ("https://evil.com/jobs/search?keywords=a", "https://linkedin.com.evil.com/company/a",
                    "https://evil.com@10.0.0.1/company/a", "ftp://linkedin.com/company/a", "https://[/",
                    "https://www.linkedin.com/feed/", "https://www.linkedin.com/jobs/search/", "https://www.linkedin.com"):
            with self.subTest(url), self.assertRaises(PageInvalide):
                analyser_url(url)


class Extraction(unittest.TestCase):
    def test_carte(self):
        self.assertEqual(extraire_cartes(CARTE.format(id=4491297947)), [{
            "id": "4491297947", "titre": "Data Engineer 4491297947", "url": "https://www.linkedin.com/jobs/view/4491297947",
            "entreprise": "ACME", "lieu": "Rabat, Morocco", "date_publication": "2026-12-01"}])

    def test_detail(self):
        html = '<h2 class="topcard__title">SRE</h2><div class="show-more-less-html__markup">Kubernetes<br>AWS</div>'
        self.assertEqual(extraire_detail(html), {"titre": "SRE", "description": "Kubernetes AWS"})


class FauxClient:
    def __init__(self, blocage_au_detail=None):
        self.details, self.blocage = 0, blocage_au_detail

    def offres(self, page, maximum):
        return extraire_cartes("".join(CARTE.format(id=1000000 + i) for i in range(3)))[:maximum]

    def detail(self, ident):
        self.details += 1
        if self.details == self.blocage:
            raise Bloque("LinkedIn refuse l'accès (code 429)")
        return {"description": "Spark"}


class Lecture(unittest.TestCase):
    URL = "https://www.linkedin.com/jobs/search/?keywords=data"

    def scraper(self, dossier, client, **config):
        s = Scraper(dossier, demarrer=False)
        s.config |= {"pages": [self.URL], "actif": True, **config}
        s._client, s.envoyees = client, []
        s._envoyer = s.envoyees.append
        return s

    def test_offre_envoyee_une_seule_fois(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient())
            s._cycle()
            s._cycle()
            self.assertEqual(len(s.envoyees), 3)
            apres_redemarrage = self.scraper(d, FauxClient())
            apres_redemarrage._cycle()
            self.assertEqual(apres_redemarrage.envoyees, [])

    def test_blocage_garde_les_offres_et_cesse_les_requetes(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient(blocage_au_detail=2), lire_descriptions=True)
            with self.assertRaises(Bloque):
                s._cycle()
            self.assertEqual(len(s.envoyees), 3)
            self.assertEqual(s._client.details, 2)

    def test_redemarrer_n_annule_pas_la_pause(self):
        with tempfile.TemporaryDirectory() as d:
            s = self.scraper(d, FauxClient())
            s._ecrire("config.json", s.config)
            s._ecrire("blocage.json", time.time() + 600)
            relance = Scraper(d)
            relance._client = None  # toute lecture échouerait
            relance.configurer(actif=False)
            relance.configurer(actif=True)
            time.sleep(0.3)
            self.assertIn("reprendra après la pause", relance.message)
            self.assertGreater(relance.prochain, time.time() + 500)
            self.assertEqual(relance.etats, {})


if __name__ == "__main__":
    unittest.main()
