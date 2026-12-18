
import requests
import zipfile
import io
from pathlib import Path
from datetime import datetime, timedelta

# Date to download
date = "20261115"

# GDELT data source
base_url = "https://data.gdeltproject.org/gdeltv2/"

# Output directory
output_dir = Path("data/raw") / date
output_dir.mkdir(parents=True, exist_ok=True)

start = datetime.strptime(date, "%Y%m%d")

downloaded = 0
skipped = 0
failed = []

# 96 files per day (every 15 minutes)
for i in range(96):

    timestamp = start + timedelta(minutes=15 * i)
    stamp = timestamp.strftime("%Y%m%d%H%M%S")

    csv_name = f"{stamp}.export.CSV"
    zip_name = csv_name + ".zip"

    url = base_url + zip_name

    if (output_dir / csv_name).exists():
        skipped += 1
        print(f"[{i+1}/96] Already exists: {csv_name}")
        continue

    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()

        with zipfile.ZipFile(io.BytesIO(response.content)) as z:
            z.extract(csv_name, output_dir)

        downloaded += 1
        print(f"[{i+1}/96] Downloaded: {csv_name}")

    except Exception as e:
        failed.append(csv_name)
        print(f"[{i+1}/96] Failed: {csv_name} - {e}")

print("\n--- DOWNLOAD SUMMARY ---")
print("Downloaded:", downloaded)
print("Already exists:", skipped)
print("Failed:", len(failed))
print("Failed files:", failed)
print("Output directory:", output_dir)