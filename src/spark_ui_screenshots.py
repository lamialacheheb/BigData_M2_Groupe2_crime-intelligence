"""
Task 8 - Spark UI captures (Jobs, Stages, shuffle detail, SQL plans).

Runs the three operations studied in Task 8 on the raw-data Parquet
(groupBy count, Sort-Merge Join, Broadcast Join), keeps the Spark session
alive and saves screenshots of the Spark UI (http://localhost:4040) with a
headless Chrome. Run it after the notebook (it needs data/processed/crimes_raw.parquet):

    python src/spark_ui_screenshots.py

Chrome is found on the PATH or through the CHROME environment variable,
for example on Windows:
    set CHROME=C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe
Without Chrome, open the printed URLs in a browser and capture them by hand
while the script waits for Enter.
"""

import json
import os
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession, functions as F  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "screenshots"


def get_json(url):
    with urllib.request.urlopen(url) as r:
        return json.load(r)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.master("local[*]").appName("M2-BigData-Group-2-Crime-Intelligence")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", 16).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext

    crimes = spark.read.parquet(str(ROOT / "data" / "processed" / "crimes_raw.parquet"))
    iucr = (spark.read.csv(str(ROOT / "data" / "raw" / "iucr_codes.csv"), header=True)
            .select(F.lpad(F.trim("iucr"), 4, "0").alias("iucr"), "index_code"))

    sc.setJobGroup("t8_groupby", "Task 8 - groupBy(district, primary_type).count() sur Parquet")
    crimes.groupBy("district", "primary_type").count().collect()

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")          # force the Sort-Merge Join
    sc.setJobGroup("t8_smj", "Task 8 - Sort-Merge Join crimes x IUCR (broadcast desactive)")
    crimes.join(iucr, "iucr").groupBy("index_code").count().collect()

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    sc.setJobGroup("t8_bhj", "Task 8 - Broadcast Join crimes x IUCR")
    crimes.join(F.broadcast(iucr), "iucr").groupBy("index_code").count().collect()

    base = sc.uiWebUrl
    app = get_json(f"{base}/api/v1/applications")[0]["id"]
    stages = get_json(f"{base}/api/v1/applications/{app}/stages")
    shuffle_stage = max(stages, key=lambda s: s.get("shuffleWriteBytes", 0))["stageId"]
    sql = get_json(f"{base}/api/v1/applications/{app}/sql?details=true&planDescription=true")

    def sql_id(keyword):
        return next(q["id"] for q in sql if keyword in q.get("planDescription", ""))

    pages = {
        "01_spark_ui_jobs.png": (f"{base}/jobs/", 1300),
        "02_spark_ui_stages.png": (f"{base}/stages/", 1300),
        "03_spark_ui_stage_shuffle_detail.png": (f"{base}/stages/stage/?id={shuffle_stage}&attempt=0", 1500),
        "04_spark_ui_sql.png": (f"{base}/SQL/", 900),
        "05_spark_ui_sql_sort_merge_join.png": (f"{base}/SQL/execution/?id={sql_id('SortMergeJoin')}", 3000),
        "06_spark_ui_sql_broadcast_join.png": (f"{base}/SQL/execution/?id={sql_id('BroadcastHashJoin')}", 2400),
    }

    chrome = os.environ.get("CHROME") or next(
        (p for p in (shutil.which(n) for n in ("google-chrome", "chromium", "chromium-browser", "chrome")) if p), None)
    if chrome is None:
        print("Chrome introuvable. Ouvrir ces pages et les capturer à la main :")
        for name, (url, _) in pages.items():
            print(f"  {name}: {url}")
        input("Appuyer sur Entrée une fois les captures enregistrées dans output/screenshots/ ...")
    else:
        for name, (url, height) in pages.items():
            subprocess.run([chrome, "--headless=new", "--no-sandbox", "--disable-gpu", "--hide-scrollbars",
                            f"--window-size=1400,{height}", f"--screenshot={OUT / name}", url],
                           check=True, capture_output=True, timeout=120)
            print("saved", OUT / name)
    spark.stop()


if __name__ == "__main__":
    main()
