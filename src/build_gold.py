"""
Gold layer - football indicators

Input  : Silver (Parquet)
Output : Parquet + a readable CSV copy of each table:
  league_season_summary   : per league and per season
  league_summary          : per league (3 seasons combined)
  team_season_table       : standings per team and per season (points, goals, shots)
  shots_goals_correlation : relation between shots / shots on target and goals (per team-season)

Parquet tables are written to <gold>/<name>, CSV copies to <gold>_csv/<name>
(e.g. s3a://<BUCKET>/gold/ and s3a://<BUCKET>/gold_csv/).

Usage:
  export FOOTBALL_BUCKET=<your-bucket>
  spark-submit src/build_gold.py
or, with explicit paths:
  spark-submit src/build_gold.py --silver s3a://<BUCKET>/silver/ --gold s3a://<BUCKET>/gold/
"""
import argparse
import os

from pyspark.sql import SparkSession, Window, functions as F


def parse_args():
    # The bucket name comes from the FOOTBALL_BUCKET environment variable,
    # unless full paths are given with --silver / --gold.
    bucket = os.environ.get("FOOTBALL_BUCKET")
    p = argparse.ArgumentParser(description="Silver -> Gold (football)")
    p.add_argument("--silver", default=f"s3a://{bucket}/silver/" if bucket else None,
                   required=not bucket,
                   help="Silver Parquet folder (default: s3a://$FOOTBALL_BUCKET/silver/)")
    p.add_argument("--gold", default=f"s3a://{bucket}/gold/" if bucket else None,
                   required=not bucket,
                   help="Gold output folder (default: s3a://$FOOTBALL_BUCKET/gold/)")
    return p.parse_args()


def r2(c):
    return F.round(c, 2)


def write(df, gold, name):
    base = gold.rstrip("/")
    df.write.mode("overwrite").parquet(f"{base}/{name}")
    # CSV copy (single file) to get a readable / downloadable result
    (df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}_csv/{name}"))
    print(f"\n--- {name} ---")
    df.show(60, truncate=False)


def main():
    args = parse_args()
    spark = (SparkSession.builder.appName("FootballGold")
             .config("spark.sql.shuffle.partitions", "8")   # small dataset (2 MB)
             .getOrCreate())
    spark.conf.set("spark.sql.ansi.enabled", "false")

    df = spark.read.parquet(args.silver)
    matches = (df.dropna(subset=["HomeTeam", "AwayTeam", "FTHG", "FTAG"])
                 .withColumn("TotalGoals", F.col("FTHG") + F.col("FTAG"))
                 .withColumn("HomeWin", F.when(F.col("FTHG") > F.col("FTAG"), 1).otherwise(0))
                 .withColumn("Draw", F.when(F.col("FTHG") == F.col("FTAG"), 1).otherwise(0))
                 .withColumn("AwayWin", F.when(F.col("FTHG") < F.col("FTAG"), 1).otherwise(0)))

    def summary(group_cols):
        return (matches.groupBy(*group_cols).agg(
            F.count("*").alias("MatchCount"),
            F.sum("TotalGoals").alias("TotalGoals"),
            r2(F.avg("TotalGoals")).alias("AverageGoals"),
            r2(F.avg("HomeWin") * 100).alias("HomeWinPct"),
            r2(F.avg("Draw") * 100).alias("DrawPct"),
            r2(F.avg("AwayWin") * 100).alias("AwayWinPct"),
            r2(F.avg(F.col("HS") + F.col("AS"))).alias("AvgShotsPerMatch"),
            r2(F.avg(F.col("HST") + F.col("AST"))).alias("AvgShotsOnTargetPerMatch"),
        ).orderBy(*group_cols))

    league_season = summary(["Season", "League"])
    league = summary(["League"])

    # --- Standings per team and season (one row per team and per match) ---
    home = matches.select(
        "Season", "League", F.col("HomeTeam").alias("Team"),
        F.col("FTHG").alias("GF"), F.col("FTAG").alias("GA"),
        F.col("HS").alias("Shots"), F.col("HST").alias("ShotsOnTarget"))
    away = matches.select(
        "Season", "League", F.col("AwayTeam").alias("Team"),
        F.col("FTAG").alias("GF"), F.col("FTHG").alias("GA"),
        F.col("AS").alias("Shots"), F.col("AST").alias("ShotsOnTarget"))
    games = (home.unionByName(away)
             .withColumn("Win", F.when(F.col("GF") > F.col("GA"), 1).otherwise(0))
             .withColumn("Draw", F.when(F.col("GF") == F.col("GA"), 1).otherwise(0))
             .withColumn("Loss", F.when(F.col("GF") < F.col("GA"), 1).otherwise(0)))

    teams = (games.groupBy("Season", "League", "Team").agg(
        F.count("*").alias("Played"),
        F.sum("Win").alias("Wins"), F.sum("Draw").alias("Draws"), F.sum("Loss").alias("Losses"),
        F.sum("GF").alias("GoalsFor"), F.sum("GA").alias("GoalsAgainst"),
        F.sum("Shots").alias("Shots"), F.sum("ShotsOnTarget").alias("ShotsOnTarget"))
        .withColumn("GoalDiff", F.col("GoalsFor") - F.col("GoalsAgainst"))
        .withColumn("Points", F.col("Wins") * 3 + F.col("Draws")))
    w = Window.partitionBy("Season", "League").orderBy(
        F.col("Points").desc(), F.col("GoalDiff").desc(), F.col("GoalsFor").desc())
    team_table = (teams.withColumn("Rank", F.row_number().over(w))
                  .select("Season", "League", "Rank", "Team", "Played", "Wins", "Draws", "Losses",
                          "GoalsFor", "GoalsAgainst", "GoalDiff", "Points", "Shots", "ShotsOnTarget")
                  .orderBy("Season", "League", "Rank"))

    # --- Shots / goals relationship (one observation = one team over one season) ---
    per_match = (teams
                 .withColumn("GoalsPerMatch", F.col("GoalsFor") / F.col("Played"))
                 .withColumn("ShotsPerMatch", F.col("Shots") / F.col("Played"))
                 .withColumn("SoTPerMatch", F.col("ShotsOnTarget") / F.col("Played"))
                 .withColumn("PointsPerMatch", F.col("Points") / F.col("Played")))

    def corr_table(group):
        g = per_match.groupBy(*group) if group else per_match.groupBy()
        t = g.agg(F.count("*").alias("TeamSeasons"),
                  r2(F.corr("ShotsPerMatch", "GoalsPerMatch")).alias("Corr_Shots_Goals"),
                  r2(F.corr("SoTPerMatch", "GoalsPerMatch")).alias("Corr_ShotsOnTarget_Goals"),
                  r2(F.corr("SoTPerMatch", "PointsPerMatch")).alias("Corr_ShotsOnTarget_Points"))
        return t if group else t.withColumn("League", F.lit("ALL")).select(
            "League", "TeamSeasons", "Corr_Shots_Goals", "Corr_ShotsOnTarget_Goals",
            "Corr_ShotsOnTarget_Points")

    corr = corr_table(["League"]).unionByName(corr_table([])).orderBy("League")

    write(league_season, args.gold, "league_season_summary")
    write(league, args.gold, "league_summary")
    write(team_table, args.gold, "team_season_table")
    write(corr, args.gold, "shots_goals_correlation")

    print(f"\nGold written to {args.gold} (CSV copies in {args.gold.rstrip('/')}_csv/)")
    spark.stop()


if __name__ == "__main__":
    main()
