"""Niveau 2 : entraîne et évalue le modèle MLlib (TF-IDF + régression logistique)."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import (
    IDF, CountVectorizer, IndexToString, Normalizer, StopWordsRemover, StringIndexer, Tokenizer,
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from classification import AUTRE, DOMAINES, classer_par_mots_cles, normaliser

# En dessous de cette probabilité, l'offre n'appartient sans doute à aucun des 4 domaines
# (le hasard vaut 0,25).
SEUIL_CONFIANCE = 0.40


def entrainer(spark, chemin="/data/entrainement.tsv"):
    train = _lire(spark, chemin).withColumn("texte_ml", F.col("texte_norm"))
    # Le texte est déjà sans accents, les mots vides doivent l'être aussi.
    vides = StopWordsRemover.loadDefaultStopWords("french") + StopWordsRemover.loadDefaultStopWords("english")
    sans_accents = str.maketrans("àâäçéèêëîïôöûüù", "aaaceeeeiioouuu")
    vides = sorted({m.translate(sans_accents) for m in vides})

    indexeur = StringIndexer(inputCol="domaine", outputCol="label").fit(train)
    pipeline = Pipeline(stages=[
        indexeur,
        Tokenizer(inputCol="texte_ml", outputCol="mots"),
        StopWordsRemover(inputCol="mots", outputCol="mots_utiles", stopWords=vides),
        CountVectorizer(inputCol="mots_utiles", outputCol="tf", minDF=2),
        IDF(inputCol="tf", outputCol="tfidf"),
        Normalizer(inputCol="tfidf", outputCol="features"),
        LogisticRegression(maxIter=100, regParam=0.01, family="multinomial"),
        IndexToString(inputCol="prediction", outputCol="domaine_brut", labels=indexeur.labels),
    ])
    modele = pipeline.fit(train)
    # Le StringIndexer attend la colonne `domaine`, absente des offres reçues en streaming.
    modele.stages.pop(0)
    print(f"Modèle entraîné sur {train.count()} offres.")
    return modele


def classer_par_ml(modele, df):
    """Ajoute `domaine_ml` et `confiance`. Le titre compte triple."""
    df = df.withColumn("texte_ml", F.concat_ws(" ", "titre_norm", "titre_norm", "texte_norm"))
    predit = modele.transform(df).withColumn("confiance", F.array_max(vector_to_array("probability")))
    return predit.withColumn(
        "domaine_ml",
        F.when(F.col("confiance") < SEUIL_CONFIANCE, F.lit(AUTRE)).otherwise(F.col("domaine_brut")),
    ).select(*[c for c in df.columns if c != "texte_ml"], "domaine_ml", "confiance")


def evaluer(spark, modele, chemin="/data/evaluation.tsv"):
    """Compare les deux classifieurs sur des offres écrites à la main, absentes de l'entraînement."""
    res = classer_par_ml(modele, classer_par_mots_cles(_lire(spark, chemin))).cache()
    total = res.count()
    for nom, col in (("Mots-clés", "domaine_mots_cles"), ("MLlib", "domaine_ml")):
        justes = res.filter(F.col(col) == F.col("domaine")).count()
        print(f"{nom:<10} : {justes}/{total} offres bien classées ({justes / total:.0%})")
    print("Matrice de confusion MLlib (lignes = réel, colonnes = prédit)")
    res.groupBy("domaine").pivot("domaine_ml", DOMAINES + [AUTRE]).count().na.fill(0).show()
    print("Erreurs MLlib :")
    res.filter("domaine_ml <> domaine").select(
        "domaine", "domaine_ml", F.round("confiance", 2).alias("confiance"), "texte"
    ).show(20, truncate=90)
    res.unpersist()


def _lire(spark, chemin):
    df = spark.read.csv(chemin, sep="\t", header=True, quote="", schema="domaine string, texte string")
    return df.withColumn("texte_norm", normaliser(F.col("texte"))).withColumn("titre_norm", F.lit(""))


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    session = SparkSession.builder.appName("entrainement-offres").getOrCreate()
    evaluer(session, entrainer(session))
