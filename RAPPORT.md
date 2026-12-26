# Rapport de projet : classification d'offres d'emploi en temps réel

Mini-projet Big Data, INPT. Réseau social : LinkedIn. Déploiement : Docker Compose.

## 1. Objectif

Classer chaque offre d'emploi, dès son arrivée, dans un domaine : **Data, Développement, Sécurité ou Cloud**. L'énoncé précise que
le but principal est de comprendre l'intégration entre **Kafka** et **Spark Streaming** : c'est le cœur de ce rapport.

| Niveau de l'énoncé | Réalisation | État |
|---|---|---|
| 1. Producteur, Kafka, Spark, mots-clés | Fichier lu ligne par ligne, classement affiché en console | Fait |
| 2. Spark MLlib | TF-IDF et régression logistique | Fait |
| 3. Visualisations | Tableau de bord Kibana créé automatiquement | Fait |
| 4. Réseau social en temps réel | Relecture périodique de pages LinkedIn | Fait, avec des limites |
| 5. Capsule vidéo | À enregistrer et à déposer sur Moodle | **À faire** |

Au-delà de l'énoncé : tri IT / non IT, agrégations par fenêtre de temps, cluster Spark, topic de rejets, extraction des informations
des offres et interface web avec filtres. La liste des écarts se trouve dans [ECARTS.txt](ECARTS.txt).

## 2. Vue d'ensemble du pipeline

```mermaid
flowchart LR
    F[Fichier texte] --> P[Producteur Python]
    L[Pages LinkedIn] --> S[Scraper et interface web]
    P -->|ligne de texte| K[(Kafka<br>offres-emploi<br>3 partitions)]
    S -->|JSON| K
    subgraph C[Cluster Spark : spark-master et spark-worker]
        Q1[1. Classement]
        Q2[2. Fenêtres et watermark]
        Q3[3. Rejets]
    end
    K --> Q1 & Q2 & Q3
    Q1 --> E[(Elasticsearch<br>offres-classees)]
    Q2 --> W[(Elasticsearch<br>offres-par-fenetre)]
    Q3 --> R[(Kafka<br>offres-rejetees)]
    E --> B[Kibana]
    W --> B
    E --> S
```

Le parcours d'une offre :

1. **Envoi.** Le producteur ou le scraper publie un message dans Kafka et attend l'accusé de réception (`acks=all`).
2. **Stockage.** Kafka conserve le message, même si Spark est arrêté.
3. **Lecture.** Spark lit les nouveaux messages par petits lots, toutes les 2 secondes.
4. **Contrôle.** Un message illisible part dans le topic de rejets. Les autres continuent.
5. **Classement.** Les mots-clés et le modèle MLlib donnent chacun leur avis ; celui de MLlib est retenu.
6. **Extraction.** Date limite, ville, contrat, télétravail et nombre de postes sont cherchés dans le texte.
7. **Écriture.** Le résultat s'affiche en console et s'enregistre dans Elasticsearch.
8. **Consultation.** Kibana se rafraîchit toutes les 10 secondes, l'interface web toutes les 3 secondes.

## 3. Outils Big Data utilisés

| Outil | Version | Rôle dans le projet | Pourquoi |
|---|---|---|---|
| Apache Kafka | 3.9.1, mode KRaft (sans ZooKeeper) | File de messages durable entre les sources et le traitement | Sources et traitement sont indépendants : l'un peut s'arrêter sans perte pour l'autre |
| Spark Structured Streaming | 3.5.7 | Traitement continu : classement, fenêtres, rejets | Même API que Spark classique, reprise automatique après une panne |
| Spark MLlib | 3.5.7 | Entraînement et application du modèle | Le même modèle sert en batch (évaluation) et en streaming |
| Spark Standalone | 3.5.7 | Gestion du cluster de deux conteneurs | Le plus simple à déployer, sans YARN ni Kubernetes |
| Elasticsearch | 8.17.4 | Stockage et recherche des offres classées | Filtres, tris et agrégations rapides |
| Kibana | 8.17.4 | Visualisation | Se branche directement sur Elasticsearch |
| Docker Compose | | Déploiement de l'ensemble en une commande | Environnement identique sur toute machine |

Les programmes sont en Python. L'interface web utilise FastAPI, et la lecture des pages LinkedIn `requests` et BeautifulSoup.

## 4. Principe de fonctionnement

### 4.1 Kafka

Kafka est un journal : les messages sont ajoutés à la fin et y restent après lecture (7 jours par défaut). Chaque lecteur retient sa position, l'**offset**.

- Le topic `offres-emploi` a **3 partitions**, ce qui permet à Spark de lire avec 3 tâches en parallèle.
- Les messages LinkedIn ont pour **clé** l'identifiant de l'offre. Une même offre va donc toujours dans la même partition, et ses
  versions successives restent dans l'ordre.
- Deux formats cohabitent : du texte brut (fichier) et du JSON (LinkedIn). Spark reconnaît le JSON à son accolade d'ouverture.

### 4.2 Lien entre Kafka et Spark

Spark voit le topic comme une **table qui s'allonge sans fin**. À chaque déclenchement, il lit les messages situés après le dernier
offset traité, les transforme, puis enregistre sa progression dans un **checkpoint**.

```python
spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "offres-emploi")
    .option("startingOffsets", "earliest")   # au premier lancement, tout lire
    .option("maxOffsetsPerTrigger", 200)     # au plus 200 messages par lot
    .load()
```

C'est Spark, et non Kafka, qui retient les offsets, dans son checkpoint. Si Spark s'arrête, il reprend au dernier lot terminé. Un lot
interrompu est rejoué : la livraison est « au moins une fois ». Comme l'identifiant de l'offre sert de clé dans Elasticsearch, le
rejeu remplace la ligne au lieu d'en créer une seconde.

### 4.3 Trois requêtes de streaming

Elles lisent le même topic, chacune avec son checkpoint et son rythme ([spark/stream.py](spark/stream.py)).

| Requête | Rythme | Sortie | Avec état |
|---|---|---|---|
| Classement | 2 s | Console et index `offres-classees` | Non |
| Fenêtres | 10 s | Console et index `offres-par-fenetre` | Oui |
| Rejets | 5 s | Topic Kafka `offres-rejetees` | Non |

### 4.4 Fenêtres de temps et watermark

La deuxième requête compte les offres par domaine et par tranche de 10 minutes :

```python
offres.withWatermark("recu_le", "10 minutes")
      .groupBy(window("recu_le", "10 minutes"), "domaine", "categorie")
      .agg(count("*"))
```

- **Fenêtre.** Une offre reçue à 13 h 45 compte dans la tranche 13 h 40 – 13 h 50. L'heure utilisée est celle de Kafka.
- **État.** Spark garde les comptes en cours d'un lot à l'autre.
- **Watermark.** Sans limite, Spark garderait toutes les fenêtres en mémoire. Le watermark est l'heure la plus récente reçue, moins
  10 minutes. Une fenêtre qui se termine avant cette limite est close : ses retardataires sont ignorés et son état est supprimé.
- **Mode `update`.** Un compte est publié dès qu'il change. Le mode `append` attendrait la fermeture de la fenêtre.

Une offre LinkedIn complétée après coup (contrat, date limite) n'est pas recomptée.

### 4.5 Messages illisibles

Sans précaution, un message corrompu serait mal classé ou bloquerait le flux. La troisième requête l'isole dans
`offres-rejetees`, selon le principe de la *dead letter queue*. Quatre motifs ont été testés : JSON invalide, JSON sans identifiant
ou sans titre, encodage autre que UTF-8, aucun texte. Le code prévoit aussi le message vide. L'original est gardé octet pour octet (en base64) avec
sa position : il peut être analysé, corrigé et renvoyé.

### 4.6 Cluster Spark

| Conteneur | Contenu | Ressources réglées |
|---|---|---|
| `spark-master` | Le **master**, qui attribue les ressources, et le **driver**, qui pilote l'application | 1 Go pour le driver |
| `spark-worker` | Le **worker**, qui lance l'**exécuteur** où tournent les tâches | 4 cœurs, 1,2 Go pour l'exécuteur |

Le driver découpe chaque lot en tâches et les envoie à l'exécuteur. Les modules Python partent avec elles (`--py-files`). Le dossier
des checkpoints est partagé entre les deux conteneurs, car l'exécuteur y écrit l'état des fenêtres ; sur un cluster de plusieurs
machines, HDFS ou un stockage objet jouerait ce rôle.

### 4.7 Lecture de LinkedIn

L'utilisateur liste des pages dans l'interface. Le scraper les relit à intervalle régulier, ne garde que les annonces de 2026 et
n'envoie que les nouvelles. Il n'utilise aucun compte, attend 20 secondes entre deux requêtes et se met en pause au moins 30 minutes
si LinkedIn refuse l'accès. Un compteur affiche alors le temps restant.

## 5. Classification

### 5.1 Par mots-clés (niveau 1)

Chaque domaine a sa liste de mots ([spark/classification.py](spark/classification.py)). Un mot trouvé rapporte un point, quatre s'il
est dans le titre. Le domaine qui a le plus de points l'emporte. Sans aucun mot, l'offre est « Autre IT » si elle contient du
vocabulaire informatique général, sinon « Non IT ».

### 5.2 Avec MLlib (niveau 2)

```
texte -> Tokenizer -> StopWordsRemover -> CountVectorizer -> IDF -> Normalizer -> LogisticRegression
```

- **TF-IDF** donne du poids aux mots fréquents dans l'offre mais rares ailleurs : « Kubernetes » compte plus que « équipe ».
- La **régression logistique** donne une probabilité pour six classes : les quatre domaines, « Autre IT » et « Non IT ».
- La **décision** se fait en deux temps. Si la probabilité de « Non IT » atteint 50 %, l'offre est non IT. Sinon, le domaine le plus
  probable est retenu, ou « Autre IT » si aucun ne se détache.

### 5.3 Résultats

| Jeu d'évaluation | Méthode | Tri IT / non IT | Classe exacte (6 classes) |
|---|---|---|---|
| 68 offres écrites à la main | Mots-clés | 66 (97 %) | 64 (94 %) |
| | MLlib | 63 (93 %) | 63 (93 %) |
| 31 titres LinkedIn réels | Mots-clés | 31 (100 %) | 30 (97 %) |
| | MLlib | 30 (97 %) | 29 (94 %) |

À lire avec prudence :

- Les jeux sont **petits** : une ou deux offres d'écart ne permettent pas de dire quelle méthode est la meilleure.
- Le modèle est entraîné sur **4 000 offres synthétiques** ([data/generer_entrainement.py](data/generer_entrainement.py)).
- 30 des 31 titres réels viennent d'**une seule entreprise**, et 26 sont non IT. Une offre couvrant plusieurs domaines a été écartée. Ils ont été consultés avant d'écrire le vocabulaire, donc
  ce score est sans doute optimiste, surtout pour les mots-clés.
- Erreurs typiques de MLlib : « gouvernance des données pour un groupe d'assurance » est vu comme non IT, à cause du vocabulaire de
  gestion ; « Tolerance Management Engineer » est vu comme Data.

## 6. Visualisation

- **Kibana** : total, IT et non IT, répartition par domaine, offres par fenêtre de 10 minutes, mots-clés, contrats, entreprises, accord entre
  les deux méthodes et liste des dernières offres.
- **Interface web** : offres rangées par domaine, avec filtres (catégorie, ville, contrat, télétravail, date limite), tri, et option
  pour masquer les offres dépassées, affichées sinon sur fond rouge clair. Elle sert aussi à gérer les pages LinkedIn et à vider la base.

## 7. Vérifications effectuées

Faites sur le système complet, avec des topics et des index de test.

| Vérification | Résultat |
|---|---|
| Fichier de 68 lignes, puis 6 annonces détaillées | Toutes classées et enregistrées |
| 4 messages illisibles, un par motif testé | 4 messages dans `offres-rejetees`, aucun dans Elasticsearch |
| Offre en retard de 3 heures | Ignorée par les fenêtres (watermark), mais classée et enregistrée |
| Offre en retard de 5 minutes | Comptée dans sa fenêtre |
| Arrêt brutal du worker, puis du master, avec une offre envoyée pendant chaque arrêt | Reprise automatique au redémarrage du conteneur, ni perte ni double compte |
| Mode mots-clés seul (`CLASSIFIER=keywords`) | Fonctionne sur le cluster |
| Filtres, tri, vidage de la base | Résultats conformes |
| Tests automatisés | 13 pour le scraper, 5 pour l'extraction, tous réussis |
| Lecture réelle de LinkedIn, le 22 décembre 2026 | 10 posts et 30 offres lus, puis blocage par LinkedIn (code 429) |

## 8. Limites et suites possibles

- **LinkedIn** n'offre pas de flux public et interdit la lecture automatisée sans autorisation. La lecture est donc périodique, lente et
  parfois bloquée. Une source avec une API officielle (France Travail, Adzuna) serait plus fiable.
- **Le cluster tient sur une seule machine**, avec un seul worker et un seul broker Kafka : il montre le principe, pas une vraie haute
  disponibilité.
- **Le modèle** gagnerait surtout à être entraîné sur de vraies offres étiquetées, issues d'entreprises variées.
- **Aucune authentification** sur Elasticsearch et Kibana : acceptable ici, car les ports ne sont ouverts que sur la machine locale.

## 9. Lancer le projet

```powershell
docker compose up -d --build
docker compose logs -f spark-master          # résultats en console
docker compose run --rm producer             # dans un second terminal
```

Interface : http://localhost:8000. Kibana : http://localhost:5601/app/dashboards#/view/offres-emploi. Cluster Spark : http://localhost:8090.
Toutes les commandes de démonstration sont dans le [README](README.md).
