"""Niveau 2 : entraîne et évalue le modèle MLlib (TF-IDF + régression logistique)."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import (
    IDF, CountVectorizer, Normalizer, StopWordsRemover, StringIndexer, Tokenizer,
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from classification import AUTRE_IT, CLASSES, NON_IT, classer_par_mots_cles, normaliser

# Parmi les classes IT, en dessous de cette part l'offre reste « Autre IT » (le hasard vaut 0,20).
SEUIL_DOMAINE = 0.40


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
    ])
    modele = pipeline.fit(train)
    # Le StringIndexer attend la colonne `domaine`, absente des offres reçues en streaming.
    modele.stages.pop(0)
    modele.etiquettes = indexeur.labels
    print(f"Modèle entraîné sur {train.count()} offres.")
    return modele


def classer_par_ml(modele, df):
    """Ajoute `domaine_ml` et `confiance`. Le titre compte triple.

    Décision en deux temps : l'offre est-elle informatique, puis si oui de quel domaine ?
    P(IT) est la somme des probabilités des classes IT : une offre partagée entre Data et Cloud reste IT.
    """
    df = df.withColumn("texte_ml", F.concat_ws(" ", "titre_norm", "titre_norm", "texte_norm"))
    predit = modele.transform(df).withColumn("_p", vector_to_array("probability"))
    p = {classe: F.col("_p")[i] for i, classe in enumerate(modele.etiquettes)}
    classes_it = [c for c in CLASSES if c != NON_IT]
    p_it = 1 - p[NON_IT]
    meilleure = F.greatest(*[p[c] for c in classes_it])

    choix = F.when(p_it <= 0.5, F.lit(NON_IT)).when(meilleure / p_it < SEUIL_DOMAINE, F.lit(AUTRE_IT))
    for classe in classes_it:
        choix = choix.when(p[classe] == meilleure, F.lit(classe))
    # Confiance dans la décision prise : non IT, IT sans domaine net, ou domaine précis.
    confiance = F.when(p_it <= 0.5, p[NON_IT]).when(meilleure / p_it < SEUIL_DOMAINE, p_it).otherwise(meilleure)
    return predit.withColumn("domaine_ml", choix).withColumn("confiance", confiance).select(
        *[c for c in df.columns if c != "texte_ml"], "domaine_ml", "confiance")


JEUX = {
    "Offres écrites à la main": "/data/evaluation.tsv",
    "Titres LinkedIn réels": "/data/evaluation_linkedin.tsv",
}


def evaluer(spark, modele):
    """Compare les deux classifieurs sur des offres absentes de l'entraînement."""
    for jeu, chemin in JEUX.items():
        res = classer_par_ml(modele, classer_par_mots_cles(_lire(spark, chemin))).cache()
        total = res.count()
        print(f"\n--- {jeu} : {total} offres ---")
        for nom, col in (("Mots-clés", "domaine_mots_cles"), ("MLlib", "domaine_ml")):
            exact = res.filter(F.col(col) == F.col("domaine")).count()
            tri = res.filter((F.col(col) == NON_IT) == (F.col("domaine") == NON_IT)).count()
            print(f"{nom:<10} IT / non IT : {tri}/{total} ({tri / total:.0%})   classe exacte : {exact}/{total} ({exact / total:.0%})")
        print("Matrice de confusion MLlib (lignes = réel, colonnes = prédit)")
        res.groupBy("domaine").pivot("domaine_ml", CLASSES).count().na.fill(0).show()
        print("Erreurs MLlib :")
        res.filter("domaine_ml <> domaine").select(
            "domaine", "domaine_ml", F.round("confiance", 2).alias("confiance"), "texte"
        ).show(30, truncate=90)
        res.unpersist()


def _lire(spark, chemin):
    df = spark.read.csv(chemin, sep="\t", header=True, quote="", schema="domaine string, texte string")
    return df.withColumn("texte_norm", normaliser(F.col("texte"))).withColumn("titre_norm", F.lit(""))


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    session = SparkSession.builder.appName("entrainement-offres").getOrCreate()
    evaluer(session, entrainer(session))
