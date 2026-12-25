# Classification d'offres d'emploi avec Kafka et Spark Streaming

Chaque offre est classée en temps réel dans un domaine : Data, Développement, Sécurité ou Cloud.
Une offre qui ne ressemble à aucun des quatre est marquée « Autre ».

```
data/offres.txt ── producer ──┐
                              ├─> Kafka ──> Spark Structured Streaming ──> Elasticsearch ──> Kibana
pages LinkedIn ── linkedin ───┘   (topic)   mots-clés + modèle MLlib   │                └──> interface web
                                                                       └─> console
```

## Démarrer

Il faut Docker Desktop avec environ 6 Go de mémoire.

```powershell
cd D:\INPT\INE3\S5\P2\AdvancedBigData\projet\code   # D: en majuscule, voir « Problèmes courants »
docker compose up -d --build
docker compose ps -a      # les services *-init doivent être à « Exited (0) »
```

| Adresse | Contenu |
|---|---|
| http://localhost:8000 | Interface : pages LinkedIn à lire et offres classées |
| http://localhost:5601/app/dashboards#/view/offres-emploi | Tableau de bord Kibana |
| http://localhost:4040 | Interface de Spark |

Arrêter : `docker compose down`. Ajouter `-v` efface aussi toutes les données.

## Les niveaux de l'énoncé

### Niveau 1 : fichier, Kafka, Spark, mots-clés

Dans un premier terminal, affichez les résultats de Spark :

```powershell
docker compose logs -f spark
```

Dans un second, envoyez le fichier ligne par ligne :

```powershell
docker compose run --rm producer
```

Pour montrer le niveau 1 sans MLlib :

```powershell
$env:CLASSIFIER="keywords"; docker compose up -d spark     # mots-clés seuls
Remove-Item Env:CLASSIFIER; docker compose up -d spark     # retour à MLlib
```

Pour voir les messages bruts dans Kafka :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic offres-emploi --from-beginning
```

Code : [producer/producer.py](producer/producer.py), [spark/classification.py](spark/classification.py), [spark/stream.py](spark/stream.py).

### Niveau 2 : Spark MLlib

Le modèle ([spark/train.py](spark/train.py)) est un TF-IDF suivi d'une régression logistique. Il est entraîné à chaque
démarrage de Spark, et son évaluation s'affiche au début des logs. Sous 40 % de confiance, l'offre est classée « Autre ».

| Classifieur | Offres bien classées |
|---|---|
| Mots-clés | 48 sur 52 (92 %) |
| MLlib | 49 sur 52 (94 %) |

Limites à connaître :

- L'entraînement utilise 1 600 offres **synthétiques** ([data/generer_entrainement.py](data/generer_entrainement.py)).
- L'évaluation utilise 52 offres écrites à la main ([data/evaluation.tsv](data/evaluation.tsv)), absentes de l'entraînement.
  Avec si peu d'offres, l'écart entre les deux méthodes n'est pas significatif.
- Aucun score n'a été mesuré sur de vraies offres LinkedIn étiquetées. À l'œil, des offres hors informatique (mécanique,
  commerce) sont parfois classées à tort dans un des quatre domaines, surtout quand seul leur titre est connu.

### Niveau 3 : Elasticsearch et Kibana

[kibana/setup.py](kibana/setup.py) crée l'index et le tableau de bord automatiquement : répartition par domaine, arrivées dans
le temps, mots-clés, contrats, entreprises, comparaison des deux classifieurs et dernières offres.

### Niveau 4 : LinkedIn

Dans http://localhost:8000, collez une adresse par ligne, enregistrez la liste, puis démarrez la lecture.

| Type de page | Exemple | Ce qui est lu |
|---|---|---|
| Page d'entreprise ou d'école | `https://www.linkedin.com/company/bertrandt-ag` | Ses posts publics et toutes ses offres (300 au plus) |
| Recherche d'offres | `https://www.linkedin.com/jobs/search/?keywords=devops&location=Morocco` | Les offres les plus récentes |
| Liste publique | `https://ma.linkedin.com/jobs/data-engineer-jobs` | Les offres affichées |

**Posts.** Sans connexion, LinkedIn ne montre que la dizaine de posts les plus récents d'une page. Chaque lecture ajoute les
nouveaux. Seuls les posts qui ressemblent à un recrutement sont gardés (repérage par mots-clés).

**Année.** Seules les annonces publiées en 2026 sont gardées. L'année se change dans `.env` (`ANNEE_PUBLICATION`).

**Informations extraites** par [spark/extraction.py](spark/extraction.py) : date limite, ville, télétravail, type de contrat, durée,
nombre de postes, expérience, formation et contact. Une information absente du texte est affichée « Non précisé ».
Une annonce dont la date limite est passée, ou dont les candidatures sont closes, s'affiche sur fond rouge clair.
Pour voir toutes ces informations sans LinkedIn, envoyez les exemples fictifs :

```powershell
docker compose run --rm producer /data/offres_detaillees.txt
```

**Lecture en deux temps.** La liste des offres ne donne que le titre, la ville et la date. Le détail, qui contient le contrat ou la
date limite, demande une requête par offre : 10 offres au plus sont complétées à chaque lecture.

**Blocages.** Quand LinkedIn refuse l'accès (code 429), la lecture se met en pause au moins 30 minutes, même après un redémarrage,
et l'interface affiche le temps restant. Elle reprend ensuite là où elle s'était arrêtée.

**Vider la base.** Le bouton supprime toutes les offres d'Elasticsearch, donc aussi de Kibana. Les pages suivies sont gardées et
leurs annonces reviennent à la lecture suivante. La pause demandée par LinkedIn n'est pas annulée.

**Conditions d'utilisation.** LinkedIn interdit l'accès automatisé sans son autorisation (voir
https://www.linkedin.com/robots.txt). La lecture est donc arrêtée par défaut, à lancer à petite échelle et sous votre
responsabilité. Le programme n'utilise aucun compte, attend 20 secondes entre deux requêtes et ne contourne aucun blocage.

### Niveau 5 : vidéo

Déroulé possible, à lancer après un `docker compose up -d` :

1. Le schéma ci-dessus et `docker compose ps`.
2. `docker compose logs -f spark` à côté de `docker compose run --rm producer`.
3. L'évaluation du modèle, au début des logs de Spark.
4. L'interface web : ajouter une page LinkedIn et démarrer la lecture.
5. Le tableau de bord Kibana qui se met à jour.

Lisez LinkedIn une fois avant de filmer : en cas de blocage, les offres déjà reçues restent visibles.

## Points techniques

- **Deux formats dans un même topic.** Le fichier envoie du texte brut, LinkedIn du JSON. Spark reconnaît les deux.
- **Reprise après une panne.** Spark reprend où il s'était arrêté grâce à son checkpoint. L'identifiant de l'offre sert de clé
  dans Elasticsearch, donc un lot rejoué ne crée pas de doublon. Renvoyer le même fichier met à jour les mêmes offres.
- **Sécurité.** Elasticsearch et Kibana n'ont pas de mot de passe. Les ports ne sont ouverts que sur cette machine.

Tests du scraper et de l'extraction, sans aucune requête vers LinkedIn :

```powershell
docker compose run --rm --no-deps linkedin python -m unittest -v
docker compose run --rm --no-deps spark python3 -m unittest -v test_extraction
```

## Problèmes courants

| Symptôme | Solution |
|---|---|
| `additional privileges requested` pendant la construction | Le terminal est dans `d:\…` en minuscule (cas de VS Code). Refaites `cd D:\…` avec une majuscule. |
| « LinkedIn refuse l'accès (code 429) » | Attendez la fin de la pause, réduisez le nombre de pages. Le compteur indique l'heure de reprise. |
| Rien ne s'affiche juste après le démarrage de Spark | L'entraînement et le premier lot prennent environ une minute. |
| Un port est déjà utilisé | Changez le premier numéro du port dans `docker-compose.yml`. |
