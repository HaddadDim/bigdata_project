"""
Silver layer - Football-Data.co.uk (5 leagues x 3 seasons)

Input  : 15 raw CSV files (Bronze), named <season>_<league>.csv (e.g. 2223_E0.csv)
Output : one Parquet dataset (Silver), partitioned by Season

Transformations:
  1. read file by file (columns differ from one file to another)
  2. clean column names (BOM "i>>?Div" present in the 2024-2025 files)
  3. keep the useful "match" columns (bookmaker odds columns are dropped)
  4. add missing columns (null values), then union by name
  5. add Season and League (derived from the file name)
  6. convert types: Date (dd/MM/yyyy) and numeric columns to integer
  7. remove unusable rows and duplicates (key = Div, Date, HomeTeam, AwayTeam)
  8. quality report (rows read / discarded / written)

Usage (see README.md):
  export FOOTBALL_BUCKET=<your-bucket>
  spark-submit src/transform_silver.py
or, with explicit paths:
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
    # The bucket name comes from the FOOTBALL_BUCKET environment variable,
    # unless full paths are given with --bronze / --silver.
    bucket = os.environ.get("FOOTBALL_BUCKET")
    p = argparse.ArgumentParser(description="Bronze -> Silver (football)")
    p.add_argument("--bronze", default=f"s3a://{bucket}/bronze/" if bucket else None,
                   required=not bucket,
                   help="folder containing the 15 CSV files (default: s3a://$FOOTBALL_BUCKET/bronze/)")
    p.add_argument("--silver", default=f"s3a://{bucket}/silver/" if bucket else None,
                   required=not bucket,
                   help="Parquet output folder (default: s3a://$FOOTBALL_BUCKET/silver/)")
    return p.parse_args()


def clean_name(name: str) -> str:
    # BOM read as windows-1252 => "ï»¿" ; BOM read as UTF-8 => "\ufeff"
    return name.replace("\ufeff", "").replace("ï»¿", "").strip().replace(" ", "_")


def read_one(spark, bronze, season_code, league_code):
    path = f"{bronze.rstrip('/')}/{season_code}_{league_code}.csv"
    raw = (spark.read
           .option("header", True)
           .option("inferSchema", False)          # everything as text, we convert ourselves
           .option("encoding", "ISO-8859-1")      # equivalent to windows-1252 for the accents in team names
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
             .config("spark.sql.shuffle.partitions", "8")   # small dataset (2 MB)
             .getOrCreate())
    # Invalid values -> null instead of an error (Spark 3 behaviour kept under Spark 4)
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    frames, raw_total = [], 0
    for s in SEASONS:
        for l in LEAGUES:
            df, n = read_one(spark, args.bronze, s, l)
            print(f"  {s}_{l}.csv : {n} rows")
            frames.append(df)
            raw_total += n

    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)

    # Types
    d = F.col("Date")
    df = df.withColumn("Date", F.coalesce(F.to_date(d, "dd/MM/yyyy"), F.to_date(d, "dd/MM/yy")))
    for c in INT_COLS:
        df = df.withColumn(c, F.col(c).cast("int"))

    # Rows that have a team but whose date is missing or could not be parsed.
    # Computed BEFORE dropping unusable rows (afterwards this count would always be 0).
    n_date_null = df.filter(F.col("Date").isNull() & F.col("HomeTeam").isNotNull()).count()

    # Unusable rows (no team, date or score)
    required = ["Date", "HomeTeam", "AwayTeam", "FTHG", "FTAG"]
    valid = df.dropna(subset=required)
    n_valid = valid.count()

    # Duplicates: a match is identified by (Div, Date, HomeTeam, AwayTeam)
    silver = valid.dropDuplicates(["Div", "Date", "HomeTeam", "AwayTeam"]).select(*FINAL_ORDER)
    silver.cache()
    n_silver = silver.count()

    # Consistency check: FTR (H/D/A) must match the goals.
    # eqNullSafe so that a null FTR is also counted as inconsistent.
    derived = (F.when(F.col("FTHG") > F.col("FTAG"), "H")
                .when(F.col("FTHG") < F.col("FTAG"), "A").otherwise("D"))
    n_incoherent = silver.filter(~F.col("FTR").eqNullSafe(derived)).count()

    print("\n=== Silver quality report ===")
    print(f"Rows read (Bronze)                      : {raw_total}")
    print(f"Discarded (missing date/team/score)     : {raw_total - n_valid}")
    print(f"  of which: team present, date null/unparseable : {n_date_null}")
    print(f"Duplicates removed                      : {n_valid - n_silver}")
    print(f"Rows written (Silver)                   : {n_silver}")
    print(f"FTR inconsistent with goals (incl. null): {n_incoherent}")

    (silver.write.mode("overwrite").partitionBy("Season").parquet(args.silver))
    print(f"\nSilver written to {args.silver}")
    spark.stop()


if __name__ == "__main__":
    main()
