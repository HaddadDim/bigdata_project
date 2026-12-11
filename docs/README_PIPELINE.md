# Silver / Gold Pipeline – Football Big Data

## Architecture (Medallion)

Bronze (raw CSV files) → Silver (cleaned Parquet dataset) → Gold (aggregated analytical indicators)

| Layer | S3 path (replace with your Onyxia bucket) | Contents |
|---|---|---|
| Bronze | `s3a://<BUCKET_NAME>/bronze/` | 15 CSV files (`<season>_<league>.csv`), covering 3 seasons and 5 leagues |
| Silver | `s3a://<BUCKET_NAME>/silver/` | Cleaned Parquet dataset partitioned by `Season` |
| Gold | `s3a://<BUCKET_NAME>/gold/<table>/` | 4 analytical tables in Parquet format |
| Gold CSV | `s3a://<BUCKET_NAME>/gold_csv/<table>/` | CSV copies of the 4 analytical tables |

The project covers the following leagues:

- England: E0 (Premier League)
- Spain: SP1 (La Liga)
- Germany: D1 (Bundesliga)
- Italy: I1 (Serie A)
- France: F1 (Ligue 1)

Seasons: 2022–2023 (`2223`), 2023–2024 (`2324`) and 2024–2025 (`2425`).

## Scripts

- `src/transform_silver.py`: transforms raw Bronze CSV files into a cleaned Silver Parquet dataset.
- `src/build_gold.py`: generates the four Gold analytical tables from Silver.
- `src/validate_pandas.py`: independently recalculates selected indicators using pandas and compares them with the Gold results.

## Silver Transformations

The Silver transformation applies the following operations:

1. **File-by-file reading:** reads the 15 CSV files individually because their schemas may differ (approximately 105 to 120 columns per file). The `ISO-8859-1` encoding is used to preserve special characters in team names.

2. **Column name cleaning:** removes unwanted characters from column names, including the BOM that may appear as `ï»¿Div` in some source files.

3. **Column selection:** keeps match-related information:
   `Div`, `Date`, `Time`, `HomeTeam`, `AwayTeam`, `FTHG`, `FTAG`, `FTR`, `HTHG`, `HTAG`, `HTR`, `HS`, `AS`, `HST`, `AST`, `HF`, `AF`, `HC`, `AC`, `HY`, `AY`, `HR`, `AR` and `Referee`.

   Approximately 90 bookmaker odds columns are excluded because they are outside the scope of this analysis. If `Referee` is missing from a source file, it is filled with null values.

4. **Metadata enrichment:** adds `Season` and `League` columns based on each file name.

5. **Data type conversion:** converts `Date` to the Spark `date` type using either `dd/MM/yyyy` or `dd/MM/yy`. Numeric match statistics are converted to integers.

6. **Data cleaning:** removes records with missing dates, team names or full-time scores. Duplicate matches are removed using the following key: `(Div, Date, HomeTeam, AwayTeam)`.

7. **Quality reporting:** displays the number of rows read, discarded, and written, as well as the number of duplicate records removed and inconsistent full-time results (`FTR`) compared with the scores.

The Silver dataset is stored in Parquet format and partitioned by `Season`.

## Gold Analytical Tables

Four analytical tables are generated:

### 1. `league_season_summary`

Provides indicators for each league and season:

- Number of matches
- Total goals
- Average goals per match
- Home win, draw and away win percentages
- Average total shots per match
- Average shots on target per match

### 2. `league_summary`

Contains the same indicators as `league_season_summary`, aggregated by league across all three seasons.

### 3. `team_season_table`

Provides one row per team and season, including:

- Matches played
- Wins, draws and losses
- Goals scored and conceded
- Goal difference
- Points
- Total shots and shots on target

The ranking is calculated using the following criteria, in order:

1. Points
2. Goal difference
3. Goals scored

Official head-to-head tie-breaking rules are not implemented.

### 4. `shots_goals_correlation`

Calculates Pearson correlations between team-level performance indicators. Each observation represents one team in one season.

The following relationships are calculated:

- Shots per match and goals per match
- Shots on target per match and goals per match
- Shots on target per match and points per match

Correlations are calculated for each league and across all leagues combined. Correlation does not imply causation.

## Running the Pipeline on Onyxia

Make sure that the 15 raw CSV files have been uploaded to the Bronze S3 prefix and that S3 access is correctly configured.

Set the bucket name:

```bash
export FOOTBALL_BUCKET=<BUCKET_NAME>
```

Run the Silver transformation:

```bash
spark-submit src/transform_silver.py
```

Then generate the Gold analytical tables:

```bash
spark-submit src/build_gold.py
```

The scripts use the following default paths:

- Bronze: `s3a://<BUCKET_NAME>/bronze/`
- Silver: `s3a://<BUCKET_NAME>/silver/`
- Gold Parquet: `s3a://<BUCKET_NAME>/gold/`
- Gold CSV: `s3a://<BUCKET_NAME>/gold_csv/`

Alternatively, explicit paths can be provided:

```bash
spark-submit src/transform_silver.py \
  --bronze s3a://<BUCKET_NAME>/bronze/ \
  --silver s3a://<BUCKET_NAME>/silver/

spark-submit src/build_gold.py \
  --silver s3a://<BUCKET_NAME>/silver/ \
  --gold s3a://<BUCKET_NAME>/gold/
```

## Local Testing (without S3)

The pipeline can also be tested locally, provided that PySpark is installed and the raw CSV files are available in `data/raw/`.

Run the Silver transformation:

```bash
spark-submit src/transform_silver.py \
  --bronze data/raw \
  --silver out/silver
```

Generate the Gold tables:

```bash
spark-submit src/build_gold.py \
  --silver out/silver \
  --gold out/gold
```

The resulting CSV tables are written to `out/gold_csv/`.

## Independent Validation with pandas

The `validate_pandas.py` script independently recalculates the main indicators of `league_season_summary` directly from the raw CSV files, without using Spark.

Run the validation with:

```bash
python src/validate_pandas.py \
  --raw-dir data/raw \
  --gold out/gold_csv/league_season_summary
```

The pandas implementation calculates match outcomes using the source `FTR` column, whereas Spark derives the outcomes by comparing `FTHG` and `FTAG`.

The comparison checks:

- Match count
- Total goals
- Average goals per match
- Home win percentage
- Draw percentage
- Away win percentage

**Validation results must be reported using the actual output of the script.** The pandas implementation filters missing scores but does not reproduce every Silver cleaning operation, such as date/team filtering and duplicate removal. Therefore, differences in the underlying match population must be checked before interpreting the comparison.

## Limitations

- Some matches may have missing shooting statistics (`HS`, `AS`, `HST` or `AST`). Spark ignores null values when calculating averages.
- The team ranking does not implement official head-to-head tie-breaking rules.
- The correlation analysis identifies statistical relationships, not causal effects.
- The independent pandas validation covers the league-season summary indicators, not all four Gold tables.
