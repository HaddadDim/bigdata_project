"""
Validation independante (pandas) des indicateurs Gold.

Recalcule, SANS Spark et depuis les CSV bruts, les indicateurs de league_season_summary.
Difference volontaire de methode : le % de victoires a domicile est calcule ici a partir de la
colonne FTR (resultat officiel), alors que Gold le calcule en comparant FTHG et FTAG.

Usage :
  python src/validate_pandas.py --raw-dir data/raw
  python src/validate_pandas.py --raw-dir data/raw --gold gold_csv/league_season_summary
      (--gold : dossier ou fichier CSV/Parquet de league_season_summary, pour comparer automatiquement)
"""
import argparse
import glob
import os

import pandas as pd

SEASONS = {"2223": "2022-2023", "2324": "2023-2024", "2425": "2024-2025"}
LEAGUES = {"E0": "Premier_League", "SP1": "La_Liga", "D1": "Bundesliga",
           "I1": "Serie_A", "F1": "Ligue_1"}


def compute(raw_dir):
    rows = []
    for s, sname in SEASONS.items():
        for l, lname in LEAGUES.items():
            df = pd.read_csv(os.path.join(raw_dir, f"{s}_{l}.csv"), encoding="cp1252")
            df["FTHG"] = pd.to_numeric(df["FTHG"], errors="coerce")
            df["FTAG"] = pd.to_numeric(df["FTAG"], errors="coerce")
            v = df.dropna(subset=["FTHG", "FTAG"])
            goals = v["FTHG"] + v["FTAG"]
            rows.append({
                "Season": sname, "League": lname,
                "MatchCount": len(v),
                "TotalGoals": int(goals.sum()),
                "AverageGoals": round(goals.mean(), 2),
                "HomeWinPct": round((v["FTR"] == "H").mean() * 100, 2),
                "DrawPct": round((v["FTR"] == "D").mean() * 100, 2),
                "AwayWinPct": round((v["FTR"] == "A").mean() * 100, 2),
            })
    return pd.DataFrame(rows)


def load_gold(path):
    if os.path.isdir(path):
        csvs = glob.glob(os.path.join(path, "*.csv"))
        return pd.read_csv(csvs[0]) if csvs else pd.read_parquet(path)
    return pd.read_csv(path) if path.endswith(".csv") else pd.read_parquet(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default="data/raw")
    ap.add_argument("--gold", default=None)
    a = ap.parse_args()

    ref = compute(a.raw_dir)
    print("=== Valeurs pandas (independantes) ===")
    print(ref.to_string(index=False))

    if a.gold:
        gold = load_gold(a.gold)
        m = ref.merge(gold, on=["Season", "League"], suffixes=("_pandas", "_spark"))
        ok = True
        print("\n=== Comparaison pandas vs PySpark ===")
        for c in ["MatchCount", "TotalGoals", "AverageGoals", "HomeWinPct", "DrawPct", "AwayWinPct"]:
            diff = (m[c + "_pandas"] - m[c + "_spark"]).abs().max()
            status = "OK" if diff < 0.011 else "ECART"
            ok &= status == "OK"
            print(f"{c:14s} ecart max = {diff:.4f}  {status}")
        print("\nRESULTAT :", "VALIDATION REUSSIE" if ok and len(m) == len(ref) else "A VERIFIER")


if __name__ == "__main__":
    main()
