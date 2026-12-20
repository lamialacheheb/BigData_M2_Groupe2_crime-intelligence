"""
Download the raw data used by the Crime Intelligence project.

Source: City of Chicago Open Data portal (Socrata API).
    - Crimes 2001 to Present (ijzp-q8t2), filtered on 2021-2025 (5 complete years)
    - IUCR codes reference table (c7ck-438e)
    - Community Areas reference table (igwz-8jzy), number -> name
    - ACS 5-year data by community area (t68z-cikk), total population
    - Police stations (z8bn-74gv), district number -> district name

Usage (from the repository root, with the virtual environment active):
    python src/download_data.py

Files are written to data/raw/ (ignored by Git). A small JSON log with the
download date, URLs and file sizes is written to output/logs/download_log.json,
so the README can document the extraction exactly. The official column
dictionary of the crimes dataset is saved next to it (data_dictionary_ijzp-q8t2.json).
"""

import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
LOGS = ROOT / "output" / "logs"

BASE = "https://data.cityofchicago.org/resource"
FIRST_YEAR, LAST_YEAR = 2021, 2025

CRIME_COLUMNS = (
    "id,case_number,date,block,iucr,primary_type,description,location_description,"
    "arrest,domestic,beat,district,ward,community_area,fbi_code,x_coordinate,"
    "y_coordinate,year,updated_on,latitude,longitude"
)

FILES = {
    "crimes_2021_2025.csv": (
        f"{BASE}/ijzp-q8t2.csv?$select={CRIME_COLUMNS}"
        f"&$where=year%20between%20{FIRST_YEAR}%20and%20{LAST_YEAR}"
        "&$order=id&$limit=3000000"
    ),
    "iucr_codes.csv": f"{BASE}/c7ck-438e.csv?$limit=5000",
    "community_areas.csv": f"{BASE}/igwz-8jzy.csv?$select=area_numbe,community,shape_area&$limit=500",
    "acs_community_area.csv": f"{BASE}/t68z-cikk.csv?$select=acs_year,community_area,total_population&$limit=500",
    "police_stations.csv": f"{BASE}/z8bn-74gv.csv?$select=district,district_name,address,latitude,longitude&$limit=100",
}


def download(url: str, target: Path) -> None:
    print(f"Downloading {target.name} ...", flush=True)
    with urllib.request.urlopen(url, timeout=1800) as response, open(target, "wb") as out:
        while chunk := response.read(1 << 20):
            out.write(chunk)


def save_data_dictionary() -> None:
    """Keep the official column dictionary that goes with this extraction (columns can change over time)."""
    with urllib.request.urlopen("https://data.cityofchicago.org/api/views/ijzp-q8t2.json", timeout=120) as response:
        meta = json.load(response)
    keep = set(CRIME_COLUMNS.split(","))
    columns = [{"column": c["fieldName"], "type": c["dataTypeName"], "description": (c.get("description") or "").strip()}
               for c in meta["columns"] if c["fieldName"] in keep]
    (LOGS / "data_dictionary_ijzp-q8t2.json").write_text(json.dumps(columns, indent=2, ensure_ascii=False), encoding="utf-8")


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)
    log = {"downloaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "files": []}
    for name, url in FILES.items():
        target = RAW / name
        download(url, target)
        with open(target, "rb") as f:
            lines = sum(1 for _ in f)
        size_mb = target.stat().st_size / 1024**2
        print(f"  {name}: {size_mb:.1f} MB, {lines - 1} data lines")
        log["files"].append({"file": name, "url": url, "size_mb": round(size_mb, 2), "data_lines": lines - 1})
    save_data_dictionary()
    (LOGS / "download_log.json").write_text(json.dumps(log, indent=2), encoding="utf-8")
    print("Done. Log written to output/logs/download_log.json")


if __name__ == "__main__":
    main()
