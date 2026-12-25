"""Spark Structured Streaming : Kafka -> classification -> console + Elasticsearch."""
import os
from datetime import date

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from classification import classer_par_mots_cles, normaliser
from extraction import extraire

MODE = os.environ.get("CLASSIFIER", "mllib")
if MODE not in ("keywords", "mllib"):
    raise SystemExit(f"CLASSIFIER doit valoir keywords ou mllib, pas « {MODE} ».")

SCHEMA = """id string, source string, titre string, entreprise string, lieu string,
            url string, page string, date_publication string, description string,
            type_emploi string, cloturee boolean"""
INFOS = """date_limite date, ville string, mode_travail string, type_contrat string, nb_postes int,
           duree string, experience string, formation string, contact string"""

spark = SparkSession.builder.appName("classification-offres").getOrCreate()


@F.udf(INFOS)
def informations(titre, texte, lieu, type_emploi, date_publication, recu_le):
    try:
        publiee = date.fromisoformat(date_publication or "")
    except ValueError:
        publiee = recu_le.date()
    return extraire(titre, texte, lieu, type_emploi, publiee)


modele = None
if MODE == "mllib":
    from train import classer_par_ml, entrainer, evaluer

    modele = entrainer(spark)
    evaluer(spark, modele)

messages = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
    .option("subscribe", os.environ["KAFKA_TOPIC"])
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 200)
    .option("failOnDataLoss", "false")
    .load()
    .select(F.col("value").cast("string").alias("valeur"), F.col("timestamp").alias("recu_le"), F.col("offset").alias("position"))
)

# Deux formats dans le même topic : une ligne de texte brut (fichier) ou du JSON (LinkedIn).
offres = (
    messages.withColumn("j", F.from_json("valeur", SCHEMA))
    .withColumn("est_json", F.col("j.titre").isNotNull())
    .select(
        F.when(F.col("est_json"), F.col("j.id")).otherwise(F.sha1("valeur")).alias("id"),
        F.when(F.col("est_json"), F.col("j.source")).otherwise(F.lit("fichier")).alias("source"),
        F.when(F.col("est_json"), F.col("j.titre")).otherwise(F.substring("valeur", 1, 120)).alias("titre"),
        "j.entreprise", "j.lieu", "j.url", "j.page", "j.date_publication", "j.type_emploi",
        F.coalesce("j.cloturee", F.lit(False)).alias("cloturee"),
        F.when(F.col("est_json"), F.concat_ws(". ", "j.titre", "j.description"))
        .otherwise(F.col("valeur")).alias("texte"),
        normaliser(F.when(F.col("est_json"), F.col("j.titre"))).alias("titre_norm"),
        "recu_le", "position",
    )
    .withColumn("texte_norm", normaliser(F.col("texte")))
    .filter("texte_norm <> ''")
    .withColumn("infos", informations("titre", "texte", "lieu", "type_emploi", "date_publication", "recu_le"))
    .select("*", "infos.*")
    .drop("infos", "type_emploi")
)

classees = classer_par_mots_cles(offres)
if modele is not None:
    classees = (
        classer_par_ml(modele, classees)
        .withColumn("domaine", F.col("domaine_ml"))
        .withColumn("accord", F.col("domaine_ml") == F.col("domaine_mots_cles"))
    )
else:
    classees = classees.withColumn("domaine", F.col("domaine_mots_cles"))
classees = classees.drop("titre_norm", "texte_norm")


def ecrire(lot, numero):
    # Une offre peut arriver deux fois (liste, puis version complétée) : on garde la plus récente.
    # Même identifiant = même partition Kafka, donc la position suffit à les ordonner.
    recentes = Window.partitionBy("id").orderBy(F.desc("recu_le"), F.desc("position"))
    lot = lot.withColumn("rang", F.row_number().over(recentes)).filter("rang = 1").drop("rang", "position").persist()
    try:
        nombre = lot.count()
        if nombre == 0:
            return
        print(f"\n=== Lot {numero} : {nombre} offre(s) ===")
        colonnes = ["source", "domaine", "domaine_mots_cles"]
        if modele is not None:
            colonnes += ["domaine_ml", F.round("confiance", 2).alias("confiance")]
        lot.select(*colonnes, "type_contrat", "ville", "date_limite", "titre").show(50, truncate=60)
        # L'id sert de clé : un lot rejoué après une panne ne crée pas de doublon.
        (
            lot.write.format("org.elasticsearch.spark.sql")
            .option("es.nodes", os.environ["ES_HOST"])
            .option("es.nodes.wan.only", "true")
            .option("es.mapping.id", "id")
            .mode("append")
            .save(os.environ["ES_INDEX"])
        )
    finally:
        lot.unpersist()


print(f"Classifieur : {MODE}. En attente de messages Kafka…")
(
    classees.writeStream.foreachBatch(ecrire)
    .option("checkpointLocation", f"/checkpoints/{os.environ['ES_INDEX']}-v2")
    .trigger(processingTime="2 seconds")
    .start()
    .awaitTermination()
)
