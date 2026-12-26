"""Spark Structured Streaming : trois requêtes lisent le même topic Kafka.

1. classement : chaque offre est classée, affichée, puis écrite dans Elasticsearch ;
2. fenetres   : nombre d'offres par domaine et par fenêtre de temps, avec watermark ;
3. rejets     : les messages illisibles partent dans un topic Kafka séparé.
"""
import os
import sys
from datetime import date

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from classification import NON_IT, classer_par_mots_cles, normaliser
from extraction import extraire

MODE = os.environ.get("CLASSIFIER", "mllib")
if MODE not in ("keywords", "mllib"):
    raise SystemExit(f"CLASSIFIER doit valoir keywords ou mllib, pas « {MODE} ».")
KAFKA = os.environ["KAFKA_BOOTSTRAP"]
INDEX = os.environ["ES_INDEX"]
INDEX_FENETRES = os.environ["ES_INDEX_FENETRES"]
FENETRE = os.environ.get("FENETRE", "10 minutes")
WATERMARK = os.environ.get("WATERMARK", "10 minutes")

SCHEMA = """id string, source string, titre string, entreprise string, lieu string,
            url string, page string, date_publication string, description string,
            type_emploi string, cloturee boolean, mise_a_jour boolean"""
INFOS = """date_limite date, ville array<string>, mode_travail string, type_contrat string, nb_postes int,
           duree string, experience string, formation string, contact string"""

spark = SparkSession.builder.appName("classification-offres").getOrCreate()


@F.udf(INFOS)
def informations(titre, texte, lieu, type_emploi, date_publication, recu_le):
    try:
        publiee = date.fromisoformat(date_publication or "")
    except ValueError:
        publiee = recu_le.date()
    try:
        return extraire(titre, texte, lieu, type_emploi, publiee)
    except Exception as e:  # sinon un seul texte imprévu bloquerait le flux à chaque reprise
        print(f"Extraction impossible pour « {titre} » : {e!r}", file=sys.stderr)
        return None


def lire_kafka():
    """Lit le topic et sépare ce qui est exploitable (`motif_rejet` nul) du reste."""
    valeur = F.decode("value", "UTF-8")
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", os.environ["KAFKA_TOPIC"])
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 200)
        .option("failOnDataLoss", "false")
        .load()
        .select("value", "topic", "partition", F.col("offset").alias("position"), F.col("timestamp").alias("recu_le"),
                valeur.alias("valeur"))
        # Deux formats dans le même topic : du JSON (LinkedIn) ou une ligne de texte brut (fichier).
        .withColumn("est_json", F.coalesce(F.ltrim("valeur").startswith("{"), F.lit(False)))
        .withColumn("j", F.when(F.col("est_json"), F.from_json("valeur", SCHEMA)))
    )
    absent = lambda champ: F.coalesce(F.trim(champ), F.lit("")) == ""
    return messages.withColumn(
        "motif_rejet",
        F.when(F.col("value").isNull(), "message vide")
        # Un octet invalide est remplacé au décodage : réencoder ne redonne pas l'original.
        .when(F.encode("valeur", "UTF-8") != F.col("value"), "encodage autre que UTF-8")
        .when(F.col("est_json") & F.get_json_object("valeur", "$").isNull(), "JSON invalide")
        .when(F.col("est_json") & (absent("j.id") | absent("j.titre")), "JSON sans id ou sans titre")
        .when(normaliser(F.col("valeur")).rlike("[a-z]") == False, "aucun texte"),  # noqa: E712
    )


def preparer(messages):
    return (
        messages.filter("motif_rejet IS NULL")
        .select(
            F.when(F.col("est_json"), F.col("j.id")).otherwise(F.sha1("valeur")).alias("id"),
            F.when(F.col("est_json"), F.col("j.source")).otherwise(F.lit("fichier")).alias("source"),
            F.when(F.col("est_json"), F.col("j.titre")).otherwise(F.substring("valeur", 1, 120)).alias("titre"),
            "j.entreprise", "j.lieu", "j.url", "j.page", "j.date_publication", "j.type_emploi",
            F.coalesce("j.cloturee", F.lit(False)).alias("cloturee"),
            F.coalesce("j.mise_a_jour", F.lit(False)).alias("mise_a_jour"),
            F.when(F.col("est_json"), F.concat_ws(". ", "j.titre", "j.description"))
            .otherwise(F.col("valeur")).alias("texte"),
            normaliser(F.when(F.col("est_json"), F.col("j.titre"))).alias("titre_norm"),
            "recu_le", "position",
        )
        .withColumn("texte_norm", normaliser(F.col("texte")))
    )


modele = None
if MODE == "mllib":
    from train import classer_par_ml, entrainer, evaluer

    modele = entrainer(spark)
    evaluer(spark, modele)


def classer(offres):
    offres = classer_par_mots_cles(offres)
    if modele is not None:
        offres = (
            classer_par_ml(modele, offres)
            .withColumn("domaine", F.col("domaine_ml"))
            .withColumn("accord", F.col("domaine_ml") == F.col("domaine_mots_cles"))
        )
    else:
        offres = offres.withColumn("domaine", F.col("domaine_mots_cles"))
    return offres.withColumn("categorie", F.when(F.col("domaine") == NON_IT, NON_IT).otherwise("IT"))


def vers_elasticsearch(lot, index):
    # `id` sert de clé : un lot rejoué après une panne ne crée pas de doublon.
    (
        lot.write.format("org.elasticsearch.spark.sql")
        .option("es.nodes", os.environ["ES_HOST"])
        .option("es.nodes.wan.only", "true")
        .option("es.mapping.id", "id")
        .mode("append")
        .save(index)
    )


def ecrire(lot, numero):
    # Une offre peut arriver deux fois (liste, puis version complétée) : on garde la plus récente.
    # Même identifiant = même partition Kafka, donc la position suffit à les ordonner.
    recentes = Window.partitionBy("id").orderBy(F.desc("recu_le"), F.desc("position"))
    lot = lot.withColumn("rang", F.row_number().over(recentes)).filter("rang = 1").drop("rang", "position", "mise_a_jour").persist()
    try:
        nombre = lot.count()
        if nombre == 0:
            return
        print(f"\n=== Lot {numero} : {nombre} offre(s) ===")
        colonnes = ["source", "categorie", "domaine", "domaine_mots_cles"]
        if modele is not None:
            colonnes += ["domaine_ml", F.round("confiance", 2).alias("confiance")]
        lot.select(*colonnes, "type_contrat", "ville", "date_limite", "titre").show(50, truncate=60)
        vers_elasticsearch(lot, INDEX)
    finally:
        lot.unpersist()


def ecrire_fenetres(lot, numero):
    lot = lot.persist()
    try:
        if lot.isEmpty():
            return
        print(f"\n=== Fenêtres de {FENETRE}, lot {numero} ===")
        lot.orderBy("fenetre_debut", "domaine").select("fenetre_debut", "fenetre_fin", "domaine", "offres").show(50, truncate=False)
        vers_elasticsearch(lot, INDEX_FENETRES)
    finally:
        lot.unpersist()


messages = lire_kafka()
offres = classer(preparer(messages))

# --- 1. Classement ---
(
    offres.withColumn("infos", informations("titre", "texte", "lieu", "type_emploi", "date_publication", "recu_le"))
    .select("*", "infos.*")
    .drop("infos", "type_emploi", "titre_norm", "texte_norm")
    .writeStream.queryName("classement").foreachBatch(ecrire)
    .option("checkpointLocation", f"/checkpoints/{INDEX}-v2")
    .trigger(processingTime="2 seconds")
    .start()
)

# --- 2. Fenêtres ---
# Mode « update » : le compte d'une fenêtre s'affiche dès qu'il change, sans attendre qu'elle se ferme.
# Watermark : une offre plus en retard que ce délai est ignorée, ce qui permet à Spark d'oublier les vieilles fenêtres.
(
    offres.filter(~F.col("mise_a_jour"))  # une offre complétée après coup n'est pas une nouvelle offre
    .withWatermark("recu_le", WATERMARK)
    .groupBy(F.window("recu_le", FENETRE), "domaine", "categorie")
    .agg(F.count("*").alias("offres"))
    .select(
        F.concat_ws("_", F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss"), "domaine").alias("id"),
        F.col("window.start").alias("fenetre_debut"), F.col("window.end").alias("fenetre_fin"),
        "domaine", "categorie", "offres",
    )
    .writeStream.queryName("fenetres").outputMode("update").foreachBatch(ecrire_fenetres)
    .option("checkpointLocation", f"/checkpoints/{INDEX_FENETRES}-{FENETRE.replace(' ', '')}")
    .trigger(processingTime="10 seconds")
    .start()
)

# --- 3. Rejets ---
# Le message d'origine est gardé en base64, octet pour octet, avec sa position : il peut être corrigé et renvoyé.
(
    messages.filter("motif_rejet IS NOT NULL")
    .select(F.to_json(F.struct(
        F.col("motif_rejet").alias("motif"), "valeur", F.base64("value").alias("original_base64"),
        "topic", "partition", F.col("position").alias("offset"), "recu_le",
    )).alias("value"))
    .writeStream.queryName("rejets").format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("topic", os.environ["KAFKA_TOPIC_REJETS"])
    .option("checkpointLocation", f"/checkpoints/{os.environ['KAFKA_TOPIC_REJETS']}")
    .trigger(processingTime="5 seconds")
    .start()
)

print(f"Classifieur : {MODE}. Exécuteurs : {spark.conf.get('spark.master')}. En attente de messages Kafka…")
# Si une requête échoue, le programme s'arrête et Docker le relance : elles reprennent toutes à leur checkpoint.
spark.streams.awaitAnyTermination()
