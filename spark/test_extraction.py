import unittest
from datetime import date

from extraction import extraire


def x(texte, champ, titre="", lieu=None, emploi=None, publiee=date(2026, 11, 10)):
    return extraire(titre, texte, lieu, emploi, publiee)[champ]


class Extraction(unittest.TestCase):
    def verifier(self, champ, cas):
        for texte, attendu in cas.items():
            with self.subTest(texte):
                self.assertEqual(x(texte, champ), attendu)

    def test_date_limite(self):
        self.verifier("date_limite", {
            "Date limite de candidature : 31/12/2026": date(2026, 12, 31),
            "📅 Date limite : 15 décembre 2026": date(2026, 12, 15),
            "Deadline: December 5th, 2026": date(2026, 12, 5),
            "Envoyez votre CV à rh@x.ma avant le 20 novembre": date(2026, 11, 20),
            "Candidatures ouvertes jusqu'au vendredi 9 janvier": date(2027, 1, 9),  # sans année : après publication
            "Apply before 2026-12-01": date(2026, 12, 1),
            "Dernier délai le 1er décembre 2026": date(2026, 12, 1),
            "Contrat jusqu'au 31/12/2027": None,  # fin de contrat, pas de candidature
            "Date limite : 31/02/2026": None,
            "Stage de 6 mois à partir du 1er février 2027": None,
            "Date limite : dès que possible": None,
        })

    def test_contrat(self):
        self.verifier("type_contrat", {
            "Stage PFE Bac+5, 6 mois": "PFE", "Nous recrutons en CDI à Rabat": "CDI", "𝗖𝗗𝗜 basé à Rabat": "CDI",
            "Contrat à durée déterminée": "CDD", "Offre de stage en data": "Stage", "Software engineering internship": "Stage",
            "Early stage startup, great team": None, "At this stage we need engineers": None, "Mission freelance": "Freelance",
        })
        self.assertEqual(x("Great team", "type_contrat", emploi="Full-time"), "Temps plein")
        self.assertEqual(x("CDI", "type_contrat", emploi="Full-time"), "CDI")
        self.assertEqual(x("", "type_contrat", titre="Stage Développeur"), "Stage")

    def test_postes(self):
        self.verifier("nb_postes", {
            "3 postes à pourvoir": 3, "Nombre de postes : 12": 12, "Nous recrutons deux développeurs": 2, "We have 5 open positions": 5,
            "Nous recherchons 3 ans d'expérience": None, "10 postes de travail à gérer": None, "Poste en CDI": None,
        })

    def test_lieu(self):
        self.verifier("ville", {
            "Poste basé à #Casablanca ou Rabat": ["Casablanca", "Rabat"], "Basé à Salé": ["Salé"], "Flash sale today": None,
        })
        self.assertEqual(x("Bureaux à Paris", "ville", lieu="Casablanca, Casablanca-Settat, Maroc"), ["Casablanca"])
        self.assertIsNone(x("", "ville", lieu="Maroc"))
        self.assertEqual(x("", "ville", lieu="Bordeaux"), ["Bordeaux"])
        self.verifier("mode_travail", {
            "Télétravail possible": "Télétravail", "Remote or hybrid work": "Hybride", "100% présentiel": "Sur site",
            "Remote sensing engineer": None, "Équipe dynamique": None,
        })

    def test_autres(self):
        self.verifier("experience", {"Minimum 3 à 5 ans d'expérience": "3 à 5 ans", "5+ years of experience": "5 ans",
                                     "Expérience de 1 an minimum": None, "Entreprise créée il y a 20 ans": None})
        self.verifier("duree", {"Stage de 4 à 6 mois": "4 à 6 mois", "CDI, 6 mois d'expérience": None})
        self.verifier("contact", {"CV à recrutement.stage@exemple.com.": "recrutement.stage@exemple.com"})
        self.verifier("formation", {"Diplôme Bac + 5": "Bac+5"})
        self.assertEqual(set(extraire(None, None, None, None, date(2026, 1, 1)).values()), {None})


if __name__ == "__main__":
    unittest.main()
