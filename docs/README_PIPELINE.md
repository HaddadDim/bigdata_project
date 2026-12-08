# Pipeline Silver / Gold - Football Big Data

## Architecture (medaillon)
Bronze (CSV bruts) -> Silver (Parquet nettoye) -> Gold (indicateurs agreges)

| Couche | Chemin S3 (a remplacer par votre bucket Onyxia) | Contenu |
|---|---|---|
| Bronze | `s3a://<BUCKET>/bronze/` | 15 CSV `<saison>_<championnat>.csv` (2223/2324/2425 x E0/SP1/D1/I1/F1) |
| Silver | `s3a://<BUCKET>/silver/` | Parquet partitionne par `Season`, 5 330 matchs |
| Gold | `s3a://<BUCKET>/gold/<table>/` + copie CSV dans `s3a://<BUCKET>/gold_csv/<table>/` | 4 tables d'indicateurs |

## Scripts
- `src/transform_silver.py` : Bronze -> Silver
- `src/build_gold.py` : Silver -> Gold
- `src/validate_pandas.py` : verification independante avec pandas

## Transformations Silver
1. Lecture fichier par fichier (105 a 120 colonnes selon le fichier), encodage ISO-8859-1 (= windows-1252 pour les accents).
2. Nettoyage des noms de colonnes : le BOM present dans les fichiers 2024-2025 donne `ï»¿Div` -> `Div`.
3. Colonnes conservees : Div, Date, Time, HomeTeam, AwayTeam, FTHG, FTAG, FTR, HTHG, HTAG, HTR, HS, AS, HST, AST, HF, AF, HC, AC, HY, AY, HR, AR, Referee. Les ~90 colonnes de cotes bookmakers sont ecartees (hors perimetre de l'analyse). `Referee` absent de certains fichiers -> null.
4. Ajout de `Season` et `League` a partir du nom de fichier.
5. Date : format source `dd/MM/yyyy` -> type `date`. Colonnes numeriques -> `int`.
6. Lignes sans date, equipe ou score ecartees ; doublons supprimes sur la cle (Div, Date, HomeTeam, AwayTeam).
7. Rapport qualite affiche a l'execution (lignes lues / ecartees / ecrites, coherence FTR).

Resultat constate : 5 330 lignes lues, 0 ecartee, 0 doublon, 5 330 ecrites, 0 FTR incoherent, 0 date nulle.

## Tables Gold
- `league_season_summary` : par championnat et saison - matchs, buts, moyenne de buts, % victoires domicile / nuls / exterieur, tirs et tirs cadres par match.
- `league_summary` : mêmes indicateurs, 3 saisons cumulees.
- `team_season_table` : classement par equipe et saison (V/N/D, buts, difference, points, tirs, tirs cadres). Departage : points, difference de buts, buts marques (les regles officielles par confrontation directe ne sont pas appliquees).
- `shots_goals_correlation` : correlation de Pearson, par championnat, entre tirs (ou tirs cadres) par match et buts (ou points) par match. Une observation = une equipe sur une saison.

## Lancement sur Onyxia
```bash
export FOOTBALL_BUCKET=<votre-bucket>      # sinon passer --bronze/--silver/--gold
spark-submit src/transform_silver.py
spark-submit src/build_gold.py
```
ou avec chemins explicites :
```bash
spark-submit src/transform_silver.py --bronze s3a://<BUCKET>/bronze/ --silver s3a://<BUCKET>/silver/
spark-submit src/build_gold.py --silver s3a://<BUCKET>/silver/ --gold s3a://<BUCKET>/gold/
```
Test en local (sans S3) :
```bash
spark-submit src/transform_silver.py --bronze data/raw --silver out/silver
spark-submit src/build_gold.py --silver out/silver --gold out/gold
```

## Validation independante (pandas)
```bash
python src/validate_pandas.py --raw-dir data/raw --gold out/gold_csv/league_season_summary
```
Methode differente : pandas calcule le % de victoires a domicile avec la colonne `FTR`, Spark le fait en comparant `FTHG` et `FTAG`. Resultat : ecart max 0.00 sur les 15 couples saison/championnat -> validation reussie.

Exemple (Premier League 2022-2023) : pandas = Spark = 2.85 buts/match, 380 matchs.
Verification externe : Man City 89 pts, Arsenal 84 pts en 2022-2023 (conforme au classement reel).

## Limites
- 1 match sans donnees de tirs (HS/HST nulles) : ignore dans les moyennes de tirs.
- Correlation != causalite.
