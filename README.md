# bigdata_project
# Big Data Project – What drives a football team's victory?

## Authors
- <MONERO>, <Mathyas> (Onyxia ID: `<m-monero-ece>`)
- <Haddad>, <Dimitri> (Onyxia ID: `<user2>`)

Group: `<Gr11>`

## Prerequisites
- Onyxia account with an S3 bucket, and a VSCode/Jupyter + PySpark service (Python 3.10+, Spark 3.4+).
- Trino service on Onyxia (or Spark SQL as a fallback) to run the Gold layer.
- `pip install -r requirements.txt`
- S3 credentials exported by Onyxia: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`; plus `export S3_BUCKET=<your-bucket>`.

## Dataset
- **Name:** Football-Data.co.uk match results & statistics (5 leagues: E0, SP1, D1, I1, F1; seasons 2021/22 to 2025/26)
- **URL:** https://www.football-data.co.uk/data.php (files: `https://www.football-data.co.uk/mmz4281/<SSSS>/<LEAGUE>.csv`)
- **License:** no explicit license; free to use with source credit. Raw data is therefore **not** committed to Git, only kept in S3.
- **Download date:** `<2026-12-05>`
- **Size:** `<x.x> MB` 

## Problem statement
Which match statistics (shots, shots on target, corners, fouls, cards, home advantage) are most associated with winning a football match? Do these factors differ between the five major European leagues? We verify results by recomputing league tables independently with pandas and comparing them with the Gold layer.

## S3 paths
| Layer | Path |
|---|---|
| Bronze (raw CSV) | `s3://<bucket>/bronze/football/season=<SSSS>/league=<L>/<L>.csv` |
| Silver (clean Parquet) | `s3://<bucket>/silver/football/matches/` (partitioned by `league`) |
| Silver quality report | `s3://<bucket>/silver/football/_quality_report/` |
| Gold (tables) | `s3://<bucket>/gold/football/<table>/` |

## Reproduction
```bash
git clone <repo-url> && cd bigdata_project && pip install -r requirements.txt
export S3_BUCKET=<your-bucket>

# 1. Download CSVs and upload to Bronze (idempotent, safe to re-run)
python src/download_data.py

# 2. Bronze -> Silver (PySpark: typing, dedup, missing values, quality report)
spark-submit src/bronze_to_silver.py        # or: python src/bronze_to_silver.py

# 3. Silver -> Gold (run the statements of src/silver_to_gold.sql in Trino, in order)

# 4. Independent validation (pandas on raw CSVs vs Gold standings)
python src/validation.py --league E0 --season 2425
```

