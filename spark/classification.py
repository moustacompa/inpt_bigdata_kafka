"""Prétraitement commun et classifieur par mots-clés (niveau 1)."""
from functools import reduce

from pyspark.sql import functions as F

DOMAINES = ["Data", "Développement", "Sécurité", "Cloud"]
AUTRE_IT = "Autre IT"  # offre informatique hors des quatre domaines
NON_IT = "Non IT"
CLASSES = DOMAINES + [AUTRE_IT, NON_IT]

# Écrits sous forme normalisée : minuscules, sans accents, tirets remplacés par des espaces.
MOTS_CLES = {
    "Data": [
        "data", "donnees", "big data", "data engineer", "data scientist", "data analyst",
        "machine learning", "deep learning", "intelligence artificielle", "spark", "hadoop",
        "kafka", "airflow", "etl", "power bi", "tableau", "bi", "business intelligence",
        "datawarehouse", "data warehouse", "snowflake", "databricks", "dbt", "pandas",
        "tensorflow", "pytorch", "statistiques", "statistics", "nlp", "mlops", "talend",
    ],
    "Développement": [
        "developpeur", "developpeuse", "developer", "software engineer", "ingenieur logiciel",
        "full stack", "fullstack", "front end", "frontend", "back end", "backend", "java",
        "spring", "spring boot", "javascript", "typescript", "react", "angular", "vue.js",
        "node.js", "php", "laravel", "symfony", ".net", "c#", "c++", "django", "flutter",
        "android", "ios", "mobile", "api rest", "rest api", "html", "css",
    ],
    "Sécurité": [
        "securite", "security", "cybersecurite", "cybersecurity", "cyber", "soc", "siem",
        "pentest", "pentester", "test d intrusion", "tests d intrusion", "penetration testing",
        "vulnerabilites", "vulnerabilities", "vulnerability", "iso 27001", "rssi", "ciso",
        "firewall", "pare feu", "iam", "forensic", "incident response", "reponse a incident",
        "reponse aux incidents", "edr", "owasp", "cryptographie", "threat", "malware", "splunk",
    ],
    "Cloud": [
        "cloud", "aws", "azure", "gcp", "google cloud", "devops", "sre", "site reliability",
        "kubernetes", "docker", "terraform", "ansible", "ci cd", "jenkins", "gitlab ci",
        "helm", "openshift", "infrastructure as code", "infrastructure", "cloudformation",
        "serverless", "prometheus", "grafana", "vmware", "openstack", "finops", "argocd",
    ],
}

# Vocabulaire informatique général, consulté seulement si aucun des quatre domaines n'est reconnu.
MOTS_IT = [
    "informatique", "informaticien", "informaticienne", "it support", "it manager", "it project", "software", "logiciel", "logiciels", "programmation", "helpdesk", "erp",
    "sap", "odoo", "itil", "projet si", "systeme d information", "systemes d information", "support technique", "testeur", "qa",
    "product owner", "scrum master", "cisco", "reseaux", "softwareentwickler", "web", "digital", "numerique", "linux", "sql", "python",
]

_ACCENTS = "àâäáãçéèêëíîïìñóôöòõúûüùÿ"
_SANS = "aaaaaceeeeiiiinooooouuuuy"


def normaliser(col):
    """Minuscules, sans accents, un espace entre chaque mot. Garde c++, c#, .net et node.js."""
    texte = F.translate(F.lower(F.coalesce(col, F.lit(""))), _ACCENTS, _SANS)
    texte = F.regexp_replace(texte, r"[^a-z0-9+#.]+", " ")
    texte = F.regexp_replace(texte, r"\.+(?=\s|$)", " ")  # points de fin de phrase
    return F.trim(F.regexp_replace(texte, r"\s+", " "))


def _contient(texte_norm, mot):
    # Entouré d'espaces : « java » ne doit pas être trouvé dans « javascript ».
    return F.concat(F.lit(" "), texte_norm, F.lit(" ")).contains(f" {mot} ")


def classer_par_mots_cles(df, texte="texte_norm", titre="titre_norm"):
    """Ajoute `domaine_mots_cles` et `mots_trouves`.

    Un mot trouvé vaut 1 point pour son domaine, 4 s'il est dans le titre.
    À égalité, l'ordre de DOMAINES décide. Aucun mot trouvé : « Autre IT » si le texte
    contient du vocabulaire informatique général, sinon « Non IT ».
    """
    scores = {}
    trouves = []
    for domaine, mots in MOTS_CLES.items():
        points = []
        for mot in mots:
            present = _contient(F.col(texte), mot)
            points.append(present.cast("int") + 3 * _contient(F.col(titre), mot).cast("int"))
            trouves.append(F.when(present, F.lit(mot)))
        scores[domaine] = reduce(lambda a, b: a + b, points)

    # Les scores deviennent des colonnes pour n'être calculés qu'une fois.
    for i, domaine in enumerate(DOMAINES):
        df = df.withColumn(f"_s{i}", scores[domaine])
    maximum = F.greatest(*[F.col(f"_s{i}") for i in range(len(DOMAINES))])
    general = reduce(lambda a, b: a | b, [_contient(F.col(texte), mot) for mot in MOTS_IT])
    choix = F.when((maximum == 0) & general, F.lit(AUTRE_IT)).when(maximum == 0, F.lit(NON_IT))
    for i, domaine in enumerate(DOMAINES):
        choix = choix.when(F.col(f"_s{i}") == maximum, F.lit(domaine))
    return (
        df.withColumn("domaine_mots_cles", choix)
        .withColumn("mots_trouves", F.array_compact(F.array(*trouves)))
        .drop(*[f"_s{i}" for i in range(len(DOMAINES))])
    )
