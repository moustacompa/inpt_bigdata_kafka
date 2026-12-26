# Classification d'offres d'emploi avec Kafka et Spark Streaming

Chaque offre est classée en temps réel dans un domaine : Data, Développement, Sécurité ou Cloud.
Une offre informatique hors de ces quatre domaines est marquée « Autre IT », les autres « Non IT ».

```
data/offres.txt ── producer ──┐                 ┌─ cluster Spark : master + worker ─┐
                              ├─> Kafka ───────>│ 1. classement (mots-clés + MLlib) ├─> Elasticsearch ─> Kibana, interface web
pages LinkedIn ── linkedin ───┘  offres-emploi  │ 2. fenêtres de 10 min + watermark ├─> Elasticsearch
                                                │ 3. rejet des messages illisibles  ├─> Kafka, topic offres-rejetees
                                                └───────────────────────────────────┘
```

Détails : [RAPPORT.md](RAPPORT.md). Écarts avec l'énoncé : [ECARTS.txt](ECARTS.txt).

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
| http://localhost:8090 | Cluster Spark : master, worker et application |
| http://localhost:8091 | Worker Spark |
| http://localhost:4040 | Application Spark : requêtes de streaming, étapes, exécuteurs |

Arrêter : `docker compose down`. Ajouter `-v` efface aussi toutes les données.

## Les niveaux de l'énoncé

### Niveau 1 : fichier, Kafka, Spark, mots-clés

Dans un premier terminal, affichez les résultats de Spark :

```powershell
docker compose logs -f spark-master
```

Dans un second, envoyez le fichier ligne par ligne :

```powershell
docker compose run --rm producer
```

Pour montrer le niveau 1 sans MLlib :

```powershell
$env:CLASSIFIER="keywords"; docker compose up -d spark-master     # mots-clés seuls
Remove-Item Env:CLASSIFIER; docker compose up -d spark-master     # retour à MLlib
```

Pour voir les messages bruts dans Kafka :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic offres-emploi --from-beginning
```

Code : [producer/producer.py](producer/producer.py), [spark/classification.py](spark/classification.py), [spark/stream.py](spark/stream.py).

### Niveau 2 : Spark MLlib

Le modèle ([spark/train.py](spark/train.py)) est un TF-IDF suivi d'une régression logistique à six classes. Il décide d'abord si
l'offre est informatique, puis de quel domaine. Il est entraîné à chaque démarrage, et son évaluation s'affiche au début des logs.
Résultats et limites : [RAPPORT.md](RAPPORT.md#5-classification).

### Streaming avancé

**Fenêtres.** Spark compte les offres par domaine et par tranche de 10 minutes, avec un retard toléré (watermark) de 10 minutes.
Les durées se changent dans `.env` (`FENETRE`, `WATERMARK`).

**Messages illisibles.** Pour en envoyer trois, puis lire le topic des rejets :

```powershell
docker compose run --rm producer /data/messages_illisibles.txt
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic offres-rejetees --from-beginning
```

**Cluster.** Pour montrer la reprise après une panne, arrêtez le worker, envoyez des offres, puis relancez-le :

```powershell
docker compose kill spark-worker
docker compose run --rm producer
docker compose start spark-worker     # les offres en attente sont traitées
```

### Niveau 3 : Elasticsearch et Kibana

[kibana/setup.py](kibana/setup.py) crée l'index et le tableau de bord automatiquement : répartition par domaine, arrivées dans
le temps, IT et non IT, mots-clés, contrats, entreprises, comparaison des deux classifieurs et dernières offres.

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

**Filtres et tri.** Au-dessus des offres : catégorie (IT ou non), ville, contrat, télétravail, date limite, et une case pour masquer
les offres dépassées. Ils portent sur toute la base ; 50 offres au plus sont affichées par domaine.

**Lecture en deux temps.** La liste des offres ne donne que le titre, la ville et la date. Le détail, qui contient le contrat ou la
date limite, demande une requête par offre : 10 offres au plus sont complétées à chaque lecture.

**Blocages.** Quand LinkedIn refuse l'accès (code 429), la lecture se met en pause au moins 30 minutes, même après un redémarrage,
et l'interface affiche le temps restant. Elle reprend ensuite là où elle s'était arrêtée.

**Vider la base.** Le bouton supprime toutes les offres et les comptes par fenêtre d'Elasticsearch, donc aussi de Kibana. Les pages suivies sont gardées et
leurs annonces reviennent à la lecture suivante. La pause demandée par LinkedIn n'est pas annulée.

**Conditions d'utilisation.** LinkedIn interdit l'accès automatisé sans son autorisation (voir
https://www.linkedin.com/robots.txt). La lecture est donc arrêtée par défaut, à lancer à petite échelle et sous votre
responsabilité. Le programme n'utilise aucun compte, attend 20 secondes entre deux requêtes et ne contourne aucun blocage.

### Niveau 5 : vidéo

Déroulé possible, à lancer après un `docker compose up -d` :

1. Le schéma ci-dessus et `docker compose ps`.
2. `docker compose logs -f spark-master` à côté de `docker compose run --rm producer`.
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
docker compose run --rm --no-deps spark-master python3 -m unittest -v test_extraction
```

## Problèmes courants

| Symptôme | Solution |
|---|---|
| `additional privileges requested` pendant la construction | Le terminal est dans `d:\…` en minuscule (cas de VS Code). Refaites `cd D:\…` avec une majuscule. |
| « LinkedIn refuse l'accès (code 429) » | Attendez la fin de la pause, réduisez le nombre de pages. Le compteur indique l'heure de reprise. |
| Rien ne s'affiche juste après le démarrage de Spark | L'entraînement et le premier lot prennent une à deux minutes. |
| Un lot semble bloqué plusieurs minutes | Le PC s'est mis en veille : Docker est alors suspendu, puis reprend. Désactivez la veille avant de filmer. |
| Un port est déjà utilisé | Changez le premier numéro du port dans `docker-compose.yml`. |
