# Big Data Football Analytics

## Authors
- Mathyas Monero
- Dimitri Haddad

## Prerequisites
- Python 3.10 or higher
- pandas and requests
- Onyxia VS Code + PySpark environment
- AWS CLI
- Valid access to the Onyxia S3 storage

## Dataset
- Name: Football-Data.co.uk Match Statistics
- URL: https://www.football-data.co.uk/
- License: Subject to the data provider's terms of use. Users must consult Football-Data.co.uk before redistributing or using the data commercially.
- Download date: December 8, 2026
- Size: 2.39 MB (15 raw CSV datasets)
- Seasons: 2022-2023, 2023-2024, 2024-2025
- Leagues: Premier League, La Liga, Bundesliga, Serie A, Ligue 1
- Format: CSV

## Problem statement
This project analyzes football match statistics across five major European leagues over three seasons. It aims to identify statistical factors associated with team performance and match outcomes.

## S3 Paths
Replace `<BUCKET_NAME>` with the actual Onyxia S3 bucket name.

- Bucket: `<BUCKET_NAME>`
- Bronze: `s3://<BUCKET_NAME>/bronze/`
- Silver: `s3://<BUCKET_NAME>/silver/`
- Gold: `s3://<BUCKET_NAME>/gold/`
- Gold CSV: `s3://<BUCKET_NAME>/gold_csv/`

## Procedure for reproduction

1. Clone the repository:

   ```bash
   git clone https://github.com/HaddadDim/bigdata_project.git
   cd bigdata_project
   ```

2. Install the Python dependencies:

   ```bash
   pip install pandas requests
   ```

3. Download the raw datasets:

   ```bash
   python src/download_data.py
   ```

4. Upload the 15 CSV files from `data/raw/` to the S3 Bronze prefix:

   ```bash
   aws s3 cp data/raw/ s3://<BUCKET_NAME>/bronze/ --recursive --exclude "*" --include "*.csv"
   ```

5. Configure the bucket variable:

   ```bash
   export FOOTBALL_BUCKET=<BUCKET_NAME>
   ```

6. Run the PySpark Silver transformation:

   ```bash
   spark-submit src/transform_silver.py
   ```

7. Generate the Gold analytical tables:

   ```bash
   spark-submit src/build_gold.py
   ```

8. Download the Gold CSV results if needed, then run the independent pandas validation:

   ```bash
   python src/validate_pandas.py --raw-dir data/raw --gold <LOCAL_GOLD_CSV_FOLDER>
   ```
