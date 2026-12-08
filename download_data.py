
from pathlib import Path
import requests
import pandas as pd

# Directory where raw datasets will be stored
RAW_DIR = Path("data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

# Three completed football seasons
SEASONS = {
    "2022-2023": "2223",
    "2023-2024": "2324",
    "2024-2025": "2425",
}

# Five major European football leagues
LEAGUES = {
    "Premier_League": "E0",
    "La_Liga": "SP1",
    "Bundesliga": "D1",
    "Serie_A": "I1",
    "Ligue_1": "F1",
}

BASE_URL = "https://www.football-data.co.uk/mmz4281"

session = requests.Session()
session.headers.update({
    "User-Agent": "BigDataFootballStudentProject/1.0"
})

manifest = []
total_bytes = 0

# Download each league dataset for every season
for season_name, season_code in SEASONS.items():
    for league_name, league_code in LEAGUES.items():

        filename = f"{season_code}_{league_code}.csv"
        filepath = RAW_DIR / filename

        url = f"{BASE_URL}/{season_code}/{league_code}.csv"

        print(f"Downloading: {league_name} - {season_name}")

        response = session.get(url, timeout=30)
        response.raise_for_status()

        # Check that the downloaded file is not empty
        if not response.content.strip():
            raise ValueError(f"Empty dataset: {url}")

        filepath.write_bytes(response.content)

        # Read the CSV using Windows-1252 encoding
        df = pd.read_csv(filepath, encoding="cp1252")

        file_size = filepath.stat().st_size
        total_bytes += file_size

        # Store dataset information
        manifest.append({
            "season": season_name,
            "league": league_name,
            "source_url": url,
            "filename": filename,
            "rows": len(df),
            "columns": len(df.columns),
            "size_bytes": file_size,
        })

        print(
            f"  Download successful: {len(df)} rows, "
            f"{file_size:,} bytes"
        )

# Generate a dataset inventory file
manifest_df = pd.DataFrame(manifest)
manifest_df.to_csv(RAW_DIR / "manifest.csv", index=False)

print("\nDownload completed successfully.")
print(f"Number of datasets: {len(manifest)}")
print(f"Total size: {total_bytes:,} bytes")
print(f"Total size: {total_bytes / (1024 * 1024):.2f} MB")
print(f"Dataset inventory: {RAW_DIR / 'manifest.csv'}")
