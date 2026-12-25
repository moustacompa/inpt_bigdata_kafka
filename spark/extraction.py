"""Extrait du texte d'une annonce : date limite, ville, télétravail, contrat, nombre de postes…

Python pur, sans Spark, pour être testable seul : python -m unittest test_extraction
Une information absente du texte vaut None : rien n'est deviné.
"""
import re
import unicodedata
from datetime import date

MOIS = {
    "janvier": 1, "janv": 1, "january": 1, "jan": 1, "fevrier": 2, "fevr": 2, "fev": 2, "february": 2, "feb": 2,
    "mars": 3, "march": 3, "mar": 3, "avril": 4, "avr": 4, "april": 4, "apr": 4, "mai": 5, "may": 5,
    "juin": 6, "june": 6, "jun": 6, "juillet": 7, "juil": 7, "july": 7, "jul": 7, "aout": 8, "august": 8, "aug": 8,
    "septembre": 9, "september": 9, "sept": 9, "sep": 9, "octobre": 10, "october": 10, "oct": 10,
    "novembre": 11, "november": 11, "nov": 11, "decembre": 12, "december": 12, "dec": 12,
}
_M = "|".join(sorted(MOIS, key=len, reverse=True))
_DATE = (
    r"(?:(?P<a1>20\d\d)-(?P<m1>\d{1,2})-(?P<j1>\d{1,2})"
    r"|(?P<j2>\d{1,2})[/.-](?P<m2>\d{1,2})(?:[/.-](?P<a2>20\d\d|\d\d))?(?!\d)"
    rf"|(?P<j3>\d{{1,2}})(?:er|st|nd|rd|th)?\s+(?:of\s+)?(?P<m3>{_M})\b\.?,?(?:\s+(?P<a3>20\d\d))?"
    rf"|(?P<m4>{_M})\b\.?\s+(?P<j4>\d{{1,2}})(?:st|nd|rd|th)?\b,?(?:\s+(?P<a4>20\d\d))?)"
)
# Expressions qui annoncent toujours une date limite…
_LIMITE = re.compile(
    r"(?:date limite|date de cloture|date d expiration|dernier delai|deadline|closing date|apply (?:by|before)"
    r"|applications? (?:close|due)|cloture des candidatures|limite de (?:candidature|depot))[^\d\n]{0,45}?" + _DATE)
# … et celles qui n'en annoncent une que s'il est question de candidature juste avant.
_AVANT = re.compile(r"(?:avant le|jusqu au|au plus tard le|d ici le|before|until|by|no later than)\s+(?:\w+day,?\s+|"
                    r"(?:lundi|mardi|mercredi|jeudi|vendredi|samedi|dimanche)\s+)?" + _DATE)
_CANDIDATURE = re.compile(r"postul|candidat|\bcv\b|envoy|envoi|dossier|apply|application|resume|submit|send")

VILLES = {
    "casablanca": "Casablanca", "casa": "Casablanca", "rabat": "Rabat", "temara": "Témara", "kenitra": "Kénitra",
    "tanger": "Tanger", "tangier": "Tanger", "tetouan": "Tétouan", "marrakech": "Marrakech", "marrakesh": "Marrakech",
    "agadir": "Agadir", "fes": "Fès", "meknes": "Meknès", "oujda": "Oujda", "nador": "Nador", "mohammedia": "Mohammedia",
    "el jadida": "El Jadida", "safi": "Safi", "settat": "Settat", "beni mellal": "Béni Mellal", "khouribga": "Khouribga",
    "benguerir": "Benguérir", "ben guerir": "Benguérir", "laayoune": "Laâyoune", "dakhla": "Dakhla", "errachidia": "Errachidia",
    "ouarzazate": "Ouarzazate", "essaouira": "Essaouira", "berrechid": "Berrechid", "bouskoura": "Bouskoura",
    "technopolis": "Rabat", "paris": "Paris", "lyon": "Lyon", "lille": "Lille", "toulouse": "Toulouse", "nantes": "Nantes",
    "bordeaux": "Bordeaux", "marseille": "Marseille", "bruxelles": "Bruxelles", "brussels": "Bruxelles", "london": "Londres",
    "londres": "Londres", "berlin": "Berlin", "munich": "Munich", "madrid": "Madrid", "barcelona": "Barcelone",
    "lisbon": "Lisbonne", "dubai": "Dubaï", "montreal": "Montréal", "tunis": "Tunis", "alger": "Alger", "dakar": "Dakar",
    "abidjan": "Abidjan", "conakry": "Conakry",
}
PAYS = {"maroc", "morocco", "france", "belgique", "belgium", "allemagne", "germany", "espagne", "spain", "portugal", "suisse",
        "switzerland", "tunisie", "tunisia", "algerie", "algeria", "senegal", "guinee", "guinea", "cote d ivoire", "canada", "italie",
        "italy", "royaume-uni", "united kingdom", "etats-unis", "united states", "union europeenne", "european union", "emea",
        "afrique", "africa", "europe", "emirats arabes unis", "united arab emirates", "roumanie", "romania", "remote", "teletravail"}
_VILLES = re.compile(r"\b(" + "|".join(sorted(VILLES, key=len, reverse=True)) + r")\b(?! settat)")

CONTRATS = [  # le premier trouvé l'emporte
    ("PFE", r"\bpfe\b|(?:projet|stages?) de fin d etudes?|final[ -]year (?:project|internship)|end[ -]of[ -]stud(?:y|ies)"),
    ("Alternance", r"\balternan(?:ce|t)|\bapprentissage professionnel|contrat d apprentissage|\bapprenti(?:e)?\b|apprenticeship|work[ -]study"),
    ("Stage", r"\bstagiaires?\b|\b(?:offres? de|en|de) stages?\b|\bstages? (?:de|d|en|au|pre|remunere|conventionne|cyber\w*|develop\w*|data)\b"
              r"|\binternships?\b|\binterns?\b|\bpraktikum\b"),
    ("CDI", r"\bcdi\b|duree indeterminee|permanent (?:contract|position|role)|\bunbefristet"),
    ("CDD", r"\bcdd\b|duree determinee|fixed[ -]term"),
    ("Intérim", r"\binterim(?:aire)?\b"),
    ("Freelance", r"\bfreelance|\bindependant\b"),
]
# Rubrique « Type d'emploi » de LinkedIn, utilisée seulement si le texte ne dit rien.
CONTRATS_LINKEDIN = {
    "internship": "Stage", "stage": "Stage", "contract": "Contrat temporaire", "contrat": "Contrat temporaire",
    "temporary": "Contrat temporaire", "temporaire": "Contrat temporaire", "full time": "Temps plein", "temps plein": "Temps plein",
    "part time": "Temps partiel", "temps partiel": "Temps partiel",
}
NOMBRES = {"un": 1, "une": 1, "one": 1, "deux": 2, "two": 2, "trois": 3, "three": 3, "quatre": 4, "four": 4, "cinq": 5, "five": 5,
           "six": 6, "sept": 7, "seven": 7, "huit": 8, "eight": 8, "neuf": 9, "nine": 9, "dix": 10, "ten": 10}
_N = r"(\d{1,3}|" + "|".join(NOMBRES) + r")"
_POSTES = [
    re.compile(r"(?:nombre|number) (?:de |of )?(?:postes?|places?|positions?|openings?|vacancies)[^\w\n]{0,4}(?:a pourvoir[^\w\n]{0,4})?" + _N + r"\b"),
    re.compile(r"\b" + _N + r" (?:postes?\b(?! de travail)|(?:open )?positions?\b|(?:job )?openings?\b|vacanc(?:y|ies)\b|stagiaires\b|profils\b)"),
    re.compile(r"\b(?:recrut\w+|recherch\w+|cherch\w+|hiring|looking for) " + _N + r" (?!ans\b|mois\b|annees?\b|years?\b|months?\b|jours?\b|of\b)[a-z]{4,}"),
]


def _simplifier(texte):
    """Minuscules sans accents ; apostrophes et # deviennent des espaces. Les lignes sont gardées."""
    # NFKC convertit aussi les lettres « stylisées » fréquentes dans les posts (𝗖𝗗𝗜 -> CDI).
    t = unicodedata.normalize("NFKD", unicodedata.normalize("NFKC", texte or "")).lower()
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"[ \t]+", " ", re.sub(r"['’`#*_]", " ", t))


def _date(m, reference):
    g = m.groupdict()
    for i in "1234":
        if g.get(f"j{i}"):
            jour, mois, annee = g[f"j{i}"], g[f"m{i}"], g.get(f"a{i}")
            break
    mois = MOIS.get(mois) or int(mois)
    jour = int(jour)
    if mois > 12 and jour <= 12:  # format américain
        jour, mois = mois, jour
    try:
        if annee:
            return date(int(annee) + (2000 if len(annee) == 2 else 0), mois, jour)
        # Sans année : la première occurrence qui suit la publication.
        d = date(reference.year, mois, jour)
        return d if d >= reference else date(reference.year + 1, mois, jour)
    except ValueError:
        return None


def _date_limite(t, reference):
    for m in _LIMITE.finditer(t):
        if d := _date(m, reference):
            return d
    for m in _AVANT.finditer(t):
        if _CANDIDATURE.search(t, max(0, m.start() - 90), m.start()) and (d := _date(m, reference)):
            return d
    return None


def _ville(t, original, lieu):
    if lieu:
        # « Casablanca, Casablanca-Settat, Maroc » : la ville vient en premier. Un pays seul n'en est pas une.
        morceaux = [m.strip() for m in lieu.split(",")]
        if len(morceaux) > 1 or _simplifier(lieu) not in PAYS:
            ville = re.sub(r"^(?:Greater|Région de|Préfecture de)\s+", "", morceaux[0])
            return VILLES.get(_simplifier(ville), ville)
    trouvees = dict.fromkeys(VILLES[m[1]] for m in _VILLES.finditer(t))
    if re.search(r"\bSal[ée]\b(?<=é)", original or ""):  # l'accent distingue Salé de l'anglais « sale »
        trouvees["Salé"] = None
    return ", ".join(list(trouvees)[:4]) or None


def _mode(t):
    if re.search(r"\bhybrid", t):
        return "Hybride"
    if re.search(r"\bteletravail\b|\ba distance\b|\bremotely\b|\bremote\b(?! (?:sensing|monitoring|access|control))|\bhome ?office\b", t):
        return "Télétravail"
    if re.search(r"\bsur site\b|\bpresentiel\b|\bon[ -]?site\b", t):
        return "Sur site"
    return None


def _contrat(titre, t, emploi):
    for zone in (titre, t):
        for nom, motif in CONTRATS:
            if re.search(motif, zone):
                return nom
    if re.match(r"\W*stage\b", titre):
        return "Stage"
    return CONTRATS_LINKEDIN.get(re.sub(r"[- ]+", " ", _simplifier(emploi)).strip())


def _postes(t):
    for motif in _POSTES:
        if m := motif.search(t):
            n = NOMBRES.get(m[1]) or int(m[1])
            if n:
                return n
    return None


def _experience(t):
    m = (re.search(r"(\d{1,2})\s*(?:a|-|–|to|et)\s*(\d{1,2})\s*(?:ans|annees|years?)", t)
         or re.search(r"(\d{1,2})\s*\+?\s*(?:ans|annees|years?)(?=[^\n.]{0,30}experience)", t)
         or re.search(r"experience[^\n.\d]{0,40}(\d{1,2})\s*\+?\s*(?:ans|annees|years?)", t))
    if not m:
        return None
    return f"{m[1]} à {m[2]} ans" if m.lastindex == 2 else f"{m[1]} an{'s' if int(m[1]) > 1 else ''}"


def extraire(titre, texte, lieu, emploi, publiee):
    """`publiee` (date) sert à compléter une date limite écrite sans année."""
    t, titre = _simplifier(texte), _simplifier(titre)
    contrat = _contrat(titre, t, emploi)
    duree = re.search(r"\b(\d{1,2})(?:\s*(?:a|-|–|to)\s*(\d{1,2}))?[ -]*(?:mois|months?)\b", t)
    formation = re.search(r"\bbac ?\+ ?(\d)", t)
    contact = re.search(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+", texte or "")
    return {
        "date_limite": _date_limite(t, publiee),
        "ville": _ville(t, texte, lieu),
        "mode_travail": _mode(t + "\n" + _simplifier(lieu)),
        "type_contrat": contrat,
        "nb_postes": _postes(t),
        # Une durée n'a de sens que pour un contrat limité ; ailleurs « 6 mois » parle souvent d'expérience.
        "duree": (f"{duree[1]} à {duree[2]} mois" if duree[2] else f"{duree[1]} mois")
        if duree and contrat in ("PFE", "Stage", "CDD", "Alternance") else None,
        "experience": _experience(t),
        "formation": f"Bac+{formation[1]}" if formation else None,
        "contact": contact[0] if contact else None,
    }
