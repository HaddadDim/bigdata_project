"""
Silver layer - Football-Data.co.uk (5 championnats x 3 saisons)

Entree  : 15 CSV bruts (Bronze), nommes  <saison>_<championnat>.csv  (ex: 2223_E0.csv)
Sortie  : un dataset Parquet (Silver), partitionne par Season

Transformations :
  1. lecture fichier par fichier (les colonnes different d'un fichier a l'autre)
  2. nettoyage des noms de colonnes (BOM "i>>?Div" present dans les fichiers 2024-2025)
  3. selection des colonnes "match" utiles (les colonnes de cotes bookmakers sont ecartees)
  4. ajout des colonnes manquantes (valeur nulle) puis union par nom
  5. ajout de Season et League (deduits du nom de fichier)
  6. conversion des types : Date (dd/MM/yyyy) et colonnes numeriques en entier
  7. suppression des lignes inutilisables et des doublons (cle = Div, Date, HomeTeam, AwayTeam)
  8. rapport de qualite (lignes lues / ecartees / ecrites)

Lancement (voir README_PIPELINE.md) :
  spark-submit src/transform_silver.py --bronze s3a://<BUCKET>/bronze/ --silver s3a://<BUCKET>/silver/
"""
import argparse
import os
from functools import reduce

from pyspark.sql import SparkSession, functions as F

SEASONS = {"2223": "2022-2023", "2324": "2023-2024", "2425": "2024-2025"}
LEAGUES = {
    "E0": "Premier_League",
    "SP1": "La_Liga",
    "D1": "Bundesliga",
    "I1": "Serie_A",
    "F1": "Ligue_1",
}

STRING_COLS = ["Div", "Time", "HomeTeam", "AwayTeam", "FTR", "HTR", "Referee"]
INT_COLS = ["FTHG", "FTAG", "HTHG", "HTAG", "HS", "AS", "HST", "AST",
            "HF", "AF", "HC", "AC", "HY", "AY", "HR", "AR"]
FINAL_ORDER = (["Season", "League", "Div", "Date", "Time", "HomeTeam", "AwayTeam"]
               + ["FTHG", "FTAG", "FTR", "HTHG", "HTAG", "HTR"]
               + ["HS", "AS", "HST", "AST", "HF", "AF", "HC", "AC", "HY", "AY", "HR", "AR", "Referee"])


def parse_args():
    bucket = os.environ.get("FOOTBALL_BUCKET", "YOUR_BUCKET")
    p = argparse.ArgumentParser(description="Bronze -> Silver (football)")
    p.add_argument("--bronze", default=f"s3a://{bucket}/bronze/",
                   help="dossier contenant les 15 CSV (defaut: s3a://$FOOTBALL_BUCKET/bronze/)")
    p.add_argument("--silver", default=f"s3a://{bucket}/silver/",
                   help="dossier de sortie Parquet")
    return p.parse_args()


def clean_name(name: str) -> str:
    # BOM lu en windows-1252 => "ï»¿" ; BOM lu en UTF-8 => "\ufeff"
    return name.replace("\ufeff", "").replace("ï»¿", "").strip().replace(" ", "_")


def read_one(spark, bronze, season_code, league_code):
    path = f"{bronze.rstrip('/')}/{season_code}_{league_code}.csv"
    raw = (spark.read
           .option("header", True)
           .option("inferSchema", False)          # tout en texte, on convertit nous-memes
           .option("encoding", "ISO-8859-1")   # identique a windows-1252 pour les accents des noms d'equipes
           .csv(path))
    raw = raw.toDF(*[clean_name(c) for c in raw.columns])
    raw_rows = raw.count()

    cols = []
    for c in ["Date"] + STRING_COLS + INT_COLS:
        cols.append((F.trim(F.col(c)) if c in raw.columns else F.lit(None).cast("string")).alias(c))
    df = raw.select(*cols)
    df = (df.withColumn("Season", F.lit(SEASONS[season_code]))
            .withColumn("League", F.lit(LEAGUES[league_code]))
            .withColumn("Div", F.coalesce(F.col("Div"), F.lit(league_code))))
    return df, raw_rows


def main():
    args = parse_args()
    spark = (SparkSession.builder.appName("FootballSilverPipeline")
             .config("spark.sql.shuffle.partitions", "8")   # petit jeu de donnees (2 Mo)
             .getOrCreate())
    # Valeurs invalides -> null au lieu d'une erreur (comportement Spark 3 conserve sous Spark 4)
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    frames, raw_total = [], 0
    for s in SEASONS:
        for l in LEAGUES:
            df, n = read_one(spark, args.bronze, s, l)
            print(f"  {s}_{l}.csv : {n} lignes")
            frames.append(df)
            raw_total += n

    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)

    # Types
    d = F.col("Date")
    df = df.withColumn("Date", F.coalesce(F.to_date(d, "dd/MM/yyyy"), F.to_date(d, "dd/MM/yy")))
    for c in INT_COLS:
        df = df.withColumn(c, F.col(c).cast("int"))

    # Lignes inutilisables (pas d'equipe, de date ou de score)
    required = ["Date", "HomeTeam", "AwayTeam", "FTHG", "FTAG"]
    valid = df.dropna(subset=required)
    n_valid = valid.count()

    # Doublons : un match est identifie par (Div, Date, HomeTeam, AwayTeam)
    silver = valid.dropDuplicates(["Div", "Date", "HomeTeam", "AwayTeam"]).select(*FINAL_ORDER)
    silver.cache()
    n_silver = silver.count()

    # Controle de coherence : FTR (H/D/A) doit correspondre aux buts
    derived = (F.when(F.col("FTHG") > F.col("FTAG"), "H")
                .when(F.col("FTHG") < F.col("FTAG"), "A").otherwise("D"))
    n_incoherent = silver.filter(F.col("FTR") != derived).count()

    print("\n=== Rapport qualite Silver ===")
    print(f"Lignes lues (Bronze)               : {raw_total}")
    print(f"Ecartees (date/equipe/score manquant): {raw_total - n_valid}")
    print(f"Doublons supprimes                 : {n_valid - n_silver}")
    print(f"Lignes ecrites (Silver)            : {n_silver}")
    print(f"FTR incoherent avec les buts       : {n_incoherent}")
    print(f"Dates non converties (null)        : {silver.filter(F.col('Date').isNull()).count()}")

    (silver.write.mode("overwrite").partitionBy("Season").parquet(args.silver))
    print(f"\nSilver ecrit dans {args.silver}")
    spark.stop()


if __name__ == "__main__":
    main()
