
# Big Data Football Analytics

## Authors
- Mathyas Monero
- Dimitri Haddad

## Prerequisites
- Python 3.10+
- pandas
- requests
- Access to Onyxia S3 storage
- Environment variable FOOTBALL_BUCKET set to the bucket name given in "S3 Paths"

## Dataset
- Name: Football-Data.co.uk Match Statistics
- Source: https://www.football-data.co.uk/
- Seasons: 2022-2023, 2023-2024, 2024-2025
- Leagues: Premier League, La Liga, Bundesliga, Serie A, Ligue 1
- Format: CSV
- Number of raw datasets: 15
- Total raw data size: 2.39 MB

- Download date: December 8, 2026

## Problem Statement
This project aims to analyze football match statistics
across the five major European leagues.

The objective is to identify statistical factors
associated with team performance and match outcomes.

## S3 Paths
- Bucket: <bucket_name>
- Bronze: s3://bucket_name/bronze/
- Silver: s3://bucket_name/silver/
- Gold: s3://bucket_name/gold/

## Procedure for Reproduction
1. Clone this repository.
2. Create and activate a Python virtual environment.
3. Install the required dependencies.
4. Run the data download script:

   python src/download_data.py

5. Upload the raw datasets to Onyxia S3.
6. Execute the data transformation pipeline.
7. Validate the final analytical results.


