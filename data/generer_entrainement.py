"""Génère entrainement.tsv : offres synthétiques étiquetées (FR et EN), tirage reproductible.

Usage : python data/generer_entrainement.py
"""
import random
from pathlib import Path

DOMAINES = {
    "Data": {
        "titres": ["Data Engineer", "Data Scientist", "Data Analyst", "Ingénieur Big Data", "Machine Learning Engineer",
                   "Analyste BI", "Consultant Business Intelligence", "Data Architect", "Ingénieur IA", "AI Engineer",
                   "Chef de projet data", "Analytics Engineer", "Statisticien", "MLOps Engineer", "Data Steward",
                   "Développeur ETL", "Développeur BI", "Consultant décisionnel", "NLP Engineer", "Data Quality Analyst"],
        "outils": ["Spark", "Hadoop", "Kafka", "Airflow", "Power BI", "Tableau", "Snowflake", "Databricks", "dbt", "Pandas",
                   "TensorFlow", "PyTorch", "scikit-learn", "SQL", "Python", "Talend", "Hive", "BigQuery", "Looker", "R",
                   "SAS", "Elasticsearch", "LLM", "RAG", "Informatica", "Qlik", "DAX", "Excel", "Redshift", "SSIS"],
        "missions": ["construire des pipelines de données", "concevoir le data warehouse", "entraîner des modèles prédictifs",
                     "créer des tableaux de bord et des rapports", "analyser de grands volumes de données",
                     "garantir la qualité des données", "modéliser les données décisionnelles", "suivre les indicateurs KPI",
                     "build data pipelines", "train machine learning models", "design dashboards and reports",
                     "analyze large datasets", "define the data governance", "perform statistical analysis",
                     "extraire des insights pour le métier", "déployer un data lake", "develop ETL jobs", "traitement du langage naturel",
                     "réaliser des études statistiques et des prévisions", "deep learning and computer vision research"],
    },
    "Développement": {
        "titres": ["Développeur Full Stack", "Développeur Java", "Software Engineer", "Développeur Front-end", "Backend Developer",
                   "Développeur PHP", "Développeur mobile", "Ingénieur logiciel", "Développeur .NET", "Frontend Engineer",
                   "Ingénieur études et développement", "Android Developer", "iOS Developer", "Tech Lead Java", "Web Developer",
                   "Développeuse React", "C++ Developer", "Développeur Python Django", "Architecte logiciel", "Développeur Odoo"],
        "outils": ["Java", "Spring Boot", "React", "Angular", "Vue.js", "Node.js", "TypeScript", "JavaScript", "PHP", "Laravel",
                   "Symfony", "C#", ".NET", "Django", "Flutter", "Kotlin", "Swift", "HTML", "CSS", "PostgreSQL", "MongoDB",
                   "GraphQL", "Git", "Hibernate", "C++", "React Native", "JUnit", "WordPress", "Python", "SQL"],
        "missions": ["développer des applications web", "concevoir des API REST", "intégrer des maquettes responsive",
                     "écrire des tests unitaires", "corriger les anomalies de l'application", "participer aux revues de code",
                     "build web applications", "design REST APIs", "write clean and tested code", "develop mobile apps",
                     "maintain the frontend codebase", "implement new product features", "refactor legacy software",
                     "développer des interfaces utilisateur", "concevoir une architecture microservices", "maintenir un site e-commerce",
                     "programmation orientée objet", "develop user interfaces", "développer de nouvelles fonctionnalités", "software design patterns"],
    },
    "Sécurité": {
        "titres": ["Analyste SOC", "Pentester", "Ingénieur cybersécurité", "Security Engineer", "Consultant sécurité", "RSSI",
                   "Cybersecurity Analyst", "Auditeur sécurité SI", "Penetration Tester", "Ingénieur sécurité réseau", "CISO",
                   "Consultant GRC", "Incident Response Analyst", "Threat Intelligence Analyst", "IAM Engineer",
                   "Architecte sécurité", "Application Security Engineer", "Forensic Analyst", "DevSecOps Engineer", "Expert cyberdéfense"],
        "outils": ["SIEM", "Splunk", "QRadar", "EDR", "Burp Suite", "Metasploit", "Nmap", "Wireshark", "Fortinet", "Palo Alto",
                   "firewall", "IDS", "IPS", "ISO 27001", "NIST", "OWASP", "Kali Linux", "CyberArk", "PKI", "MITRE ATT&CK",
                   "Nessus", "EBIOS RM", "CISSP", "CEH", "OSCP", "Active Directory", "VPN", "WAF", "Sentinel", "Python"],
        "missions": ["réaliser des tests d'intrusion", "surveiller les alertes de sécurité", "répondre aux incidents de sécurité",
                     "gérer les vulnérabilités", "auditer la sécurité du système d'information", "rédiger la politique de sécurité",
                     "monitor security alerts", "perform penetration testing", "investigate security incidents", "manage vulnerabilities",
                     "conduct risk assessments", "analyser les malwares", "administrer les pare-feu", "sensibiliser contre le phishing",
                     "protect against cyber threats", "gérer les identités et les accès", "threat hunting", "assurer la conformité et la gestion des risques",
                     "chiffrement et cryptographie", "digital forensics and malware analysis"],
    },
    "Cloud": {
        "titres": ["Ingénieur DevOps", "Cloud Engineer", "Architecte Cloud", "Site Reliability Engineer", "DevOps Engineer",
                   "Ingénieur Cloud AWS", "Azure Cloud Engineer", "Administrateur Kubernetes", "Platform Engineer", "Consultant Cloud",
                   "Ingénieur infrastructure", "Cloud Solutions Architect", "Administrateur systèmes et cloud", "GCP Engineer",
                   "Ingénieur systèmes Linux", "Infrastructure Engineer", "Cloud Operations Engineer", "Ingénieur OpenShift", "FinOps Analyst", "SRE"],
        "outils": ["AWS", "Azure", "GCP", "Kubernetes", "Docker", "Terraform", "Ansible", "Jenkins", "GitLab CI", "Helm", "ArgoCD",
                   "Prometheus", "Grafana", "Linux", "OpenShift", "CloudFormation", "VMware", "OpenStack", "Lambda", "EC2", "S3",
                   "EKS", "AKS", "Bash", "Nginx", "Pulumi", "Datadog", "GitHub Actions", "Active Directory", "Python"],
        "missions": ["automatiser le déploiement de l'infrastructure", "administrer des clusters Kubernetes", "mettre en place des pipelines CI/CD",
                     "migrer les applications vers le cloud", "superviser la production", "garantir la haute disponibilité",
                     "automate infrastructure provisioning", "operate Kubernetes clusters", "maintain CI/CD pipelines", "migrate workloads to the cloud",
                     "improve reliability and observability", "infrastructure as code", "optimiser les coûts cloud", "gérer les environnements virtualisés",
                     "administrer les serveurs Linux", "monitoring and on-call support", "sauvegarde et plan de reprise d'activité",
                     "conteneuriser les applications", "manage cloud networking and storage", "scale production systems"],
    },
}
# Offres informatiques qui n'appartiennent à aucun des quatre domaines.
AUTRE_IT = {
    "titres": ["Technicien support informatique", "Chef de projet SI", "IT Project Manager", "Helpdesk Technician", "Consultant ERP SAP",
               "Consultant fonctionnel Sage", "Testeur logiciel", "QA Tester", "Product Owner", "Scrum Master", "IT Manager", "Business Analyst IT",
               "Responsable des systèmes d'information", "Technicien réseaux et télécoms", "Network Engineer", "IT Support Specialist",
               "UX Designer", "Formateur en informatique", "Ingénieur informaticien", "IT-Projektleiter", "IT-Systemadministrator", "Directeur informatique"],
    "outils": ["SAP", "ITIL", "Jira", "Confluence", "ServiceNow", "GLPI", "Windows Server", "Office 365", "Cisco", "LAN", "WAN", "Sage", "Oracle EBS",
               "Salesforce", "Selenium", "TestRail", "Figma", "Scrum", "TCP/IP", "VoIP", "Dynamics 365", "MS Project"],
    "missions": ["assister les utilisateurs", "installer et dépanner les postes de travail", "gérer le parc informatique", "piloter des projets informatiques",
                 "rédiger les cahiers des charges", "paramétrer l'ERP", "exécuter les plans de test", "administrer les bases de données et les systèmes",
                 "maintenir le réseau informatique", "provide technical support to users", "manage IT projects", "write user stories and prioritize the backlog",
                 "test software releases and report bugs", "configure routers and switches", "maintain computer systems", "former les utilisateurs",
                 "gérer les tickets d'incidents informatiques", "coordonner les prestataires informatiques"],
}

# Métiers hors informatique : (intitulés, vocabulaire, missions).
NON_IT = {
    "mécanique": (["Ingénieur en mécanique", "Mechanical Engineer", "Dessinateur projeteur", "Design Engineer", "Ingénieur calcul de structures", "Simulation Engineer",
                   "Konstrukteur", "Entwicklungsingenieur Mechanik", "Ingénieur moteur", "Calibration Engineer", "Berechnungsingenieur", "Automotive Engineer"],
                  ["CATIA V5", "SolidWorks", "AutoCAD", "CFD", "FEM", "ANSYS", "Abaqus", "NX", "tôlerie", "thermodynamique", "crash", "tolérancement", "HVAC", "aérodynamique"],
                  ["concevoir des pièces mécaniques", "réaliser des calculs de résistance", "mettre au point des moteurs", "design mechanical parts", "run structural simulations",
                   "Konstruktion von Bauteilen", "suivre les essais sur banc", "perform engine calibration", "dimensionner des ensembles mécaniques"]),
    "électricité": (["Ingénieur électrique", "Electrical Engineer", "Électricien industriel", "Automaticien", "Elektroingenieur", "Hardware Engineer", "Hardwareentwickler",
                     "Technicien électronique", "Wiring Harness Engineer", "Ingénieur électronique de puissance"],
                    ["câblage", "faisceaux", "wiring harness", "schémas électriques", "PCB", "Hochfrequenz", "haute tension", "EPLAN", "automate Siemens", "transformateurs", "oscilloscope"],
                    ["réaliser les schémas électriques", "design electrical circuits", "installer des armoires électriques", "Entwicklung elektronischer Schaltungen",
                     "develop wiring harnesses", "contrôler les installations électriques", "layout printed circuit boards"]),
    "production": (["Ingénieur production industrielle", "Responsable maintenance", "Quality Engineer", "Technicien de maintenance", "Ingénieur qualité", "Opérateur de production",
                    "Process Engineer", "Chef d'atelier", "Produktionsleiter", "Responsable HSE", "Lean Manager"],
                   ["Lean", "Six Sigma", "ISO 9001", "Kaizen", "AMDEC", "5S", "GMAO", "usine", "machines", "IATF 16949", "chaîne de montage"],
                   ["superviser la ligne de production", "améliorer les procédés de fabrication", "contrôler la qualité des pièces", "maintain production machines",
                    "improve manufacturing processes", "Fertigung überwachen", "planifier la maintenance des équipements"]),
    "commerce": (["Commercial terrain", "Sales Manager", "Key Account Manager", "Business Developer", "Responsable commercial", "Vertriebsingenieur", "Sales Engineer",
                  "Conseiller clientèle", "Téléconseiller", "Vendeuse en boutique", "Business Development Manager", "Chef de secteur"],
                 ["prospection", "portefeuille clients", "négociation", "chiffre d'affaires", "B2B", "devis", "Vertrieb", "permis B", "showroom", "grande distribution"],
                 ["développer un portefeuille de clients", "atteindre les objectifs de vente", "negotiate contracts with customers", "develop new business and sales",
                  "Kunden betreuen", "accueillir et conseiller les clients", "répondre aux appels d'offres", "generate leads and close deals"]),
    "gestion": (["Comptable", "Accountant", "Contrôleur de gestion", "Auditeur financier", "Responsable ressources humaines", "HR Manager", "Chargé de recrutement", "Assistante de direction",
                 "Juriste d'entreprise", "Buchhalter", "Financial Controller", "Acheteur", "Secrétaire médicale", "Gestionnaire de paie", "Legal Counsel"],
                ["comptabilité", "fiscalité", "bilan", "paie", "droit du travail", "trésorerie", "facturation", "achats", "IFRS", "contrats", "déclarations fiscales"],
                ["tenir la comptabilité générale", "préparer les bilans", "gérer la paie du personnel", "recruit and onboard employees", "prepare financial statements",
                 "organiser les réunions et les déplacements", "rédiger des contrats juridiques", "négocier avec les fournisseurs", "manage payroll"]),
    "marketing": (["Chargé de communication", "Marketing Manager", "Graphiste", "Community Manager", "Journaliste", "Chef de produit", "Event Manager", "Traducteur"],
                  ["réseaux sociaux", "Photoshop", "Illustrator", "campagnes publicitaires", "marque", "événementiel", "relations presse", "SEO"],
                  ["créer des supports de communication", "organiser des événements", "plan marketing campaigns", "write press releases", "animer les réseaux sociaux"]),
    "construction et logistique": (["Ingénieur génie civil", "Civil Engineer", "Architecte d'intérieur", "Conducteur de travaux", "Chef de chantier", "Topographe", "Responsable logistique",
                                    "Magasinier", "Chauffeur livreur", "Supply Chain Manager", "Bauleiter", "Warehouse Supervisor"],
                                   ["béton", "chantier", "BTP", "métrés", "VRD", "entrepôt", "transport", "douane", "stocks", "approvisionnement", "chariot élévateur"],
                                   ["suivre les travaux sur chantier", "gérer les stocks de l'entrepôt", "supervise construction sites", "organiser les livraisons",
                                    "plan transport and customs operations", "établir les plans et les métrés"]),
    "services": (["Infirmier", "Médecin", "Nurse", "Pharmacien", "Chef de cuisine", "Serveur", "Réceptionniste d'hôtel", "Professeur de mathématiques", "Enseignant", "Teacher",
                  "Agent de nettoyage", "Agent de gardiennage", "Kinésithérapeute", "Coiffeuse", "Guide touristique", "Laborantin", "Ingénieur agronome", "Housekeeping Supervisor"],
                 ["patients", "soins", "restaurant", "hôtel", "cuisine", "élèves", "pédagogie", "clinique", "médicaments", "hygiène", "laboratoire", "agriculture", "tourisme"],
                 ["prendre soin des patients", "préparer les repas", "accueillir les clients de l'hôtel", "provide care to patients", "enseigner à des élèves",
                  "surveiller les locaux", "nettoyer les chambres", "conduct laboratory analyses", "respecter les règles d'hygiène"]),
}

# Phrases sans lien avec un domaine : le modèle doit apprendre à les ignorer.
NEUTRES = ["Poste en CDI basé à Casablanca", "Rejoignez une équipe dynamique", "Stage de fin d'études de 6 mois", "Télétravail possible",
           "Bac+5 en informatique exigé", "Expérience de 3 ans minimum", "Bon niveau d'anglais et de français", "Rabat, Maroc",
           "Join a growing international team", "Full-time position", "Strong communication skills", "Remote or hybrid work",
           "Bachelor degree in computer science", "5+ years of experience", "Salaire selon profil", "Esprit d'équipe et autonomie",
           "Vous travaillez en méthode agile Scrum", "Working in an agile environment", "Nous recrutons pour notre client",
           "Our company offers competitive benefits", "(m/w/d)", "(m/f/d)", "H/F", "Wir suchen Verstärkung für unser Team", "Pack Office et anglais",
           "Autonomie, rigueur et sens du service client", "Gestion de projet et reporting"]


# Quelques intitulés allemands, pour que la langue seule ne désigne pas une offre hors informatique.
DOMAINES["Data"]["titres"] += ["Datenanalyst", "Dateningenieur"]
DOMAINES["Développement"]["titres"] += ["Softwareentwickler", "Webentwickler", "Embedded Software Engineer"]
DOMAINES["Sécurité"]["titres"] += ["IT-Sicherheitsberater", "Informationssicherheitsbeauftragter"]
DOMAINES["Cloud"]["titres"] += ["Cloud-Architekt", "Cloud-Entwickler"]


def offre(rng, domaine):
    if domaine == "Non IT":
        titres, vocabulaire, missions = NON_IT[rng.choice(list(NON_IT))]
        d = {"titres": titres, "outils": vocabulaire, "missions": missions}
    else:
        d = AUTRE_IT if domaine == "Autre IT" else DOMAINES[domaine]
    outils = rng.sample(d["outils"], rng.randint(2, 6))
    if domaine in DOMAINES and rng.random() < 0.3:  # une vraie offre cite souvent un outil d'un autre domaine
        outils.append(rng.choice(DOMAINES[rng.choice([x for x in DOMAINES if x != domaine])]["outils"]))
    rng.shuffle(outils)
    morceaux = [", ".join(outils), *rng.sample(d["missions"], rng.randint(1, 3)), *rng.sample(NEUTRES, rng.randint(1, 3))]
    rng.shuffle(morceaux)
    tirage = rng.random()
    if tirage < 0.25:  # titre seul : c'est tout ce que donne une liste d'offres LinkedIn
        morceaux = rng.sample(NEUTRES, rng.randint(0, 1))
    if tirage < 0.85:  # parfois sans titre, pour apprendre aussi du contenu
        morceaux.insert(0, rng.choice(d["titres"]))
    return ". ".join(morceaux)


# Autant d'offres IT que non IT : un texte sans aucun mot connu reste ainsi à 50/50.
EFFECTIFS = {**dict.fromkeys(DOMAINES, 400), "Autre IT": 400, "Non IT": 2000}

if __name__ == "__main__":
    rng = random.Random(42)
    lignes = [f"{dom}\t{offre(rng, dom)}" for dom, nombre in EFFECTIFS.items() for _ in range(nombre)]
    rng.shuffle(lignes)
    sortie = Path(__file__).with_name("entrainement.tsv")
    sortie.write_text("domaine\ttexte\n" + "\n".join(lignes) + "\n", encoding="utf-8", newline="\n")
    print(f"{len(lignes)} offres écrites dans {sortie}")
