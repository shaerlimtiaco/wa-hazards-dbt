"""Extract the USGS 30-day earthquake feed and load it, untouched, into BigQuery (raw layer).

ELT: no cleaning here. Each earthquake is stored as its original JSON text.
All cleaning happens later in dbt, in SQL.
"""
import json
from datetime import datetime, timezone

import requests
from google.cloud import bigquery

import gzip
from pathlib import Path

URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_month.geojson"
TABLE = "wa-hazards-dbt.raw.usgs_earthquakes"

# Extract
resp = requests.get(URL, timeout=60)
resp.raise_for_status()
data = resp.json()
feed_count = data["metadata"]["count"]

# Shape each feature as one raw row: its ID, its full JSON, and when we loaded it
loaded_at = datetime.now(timezone.utc).isoformat()
rows = [
    {"feature_id": f["id"], "feature_json": json.dumps(f), "loaded_at": loaded_at}
    for f in data["features"]
]

archive = Path("archive")
archive.mkdir(exist_ok=True)
stamp = loaded_at[:19].replace(":", "-")
with gzip.open(archive / f"usgs_{stamp}.geojson.gz", "wt", encoding="utf-8") as f:
    json.dump(data, f)
print(f"Archived:         archive/usgs_{stamp}.geojson.gz")

# Load
schema = [
    bigquery.SchemaField("feature_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("feature_json", "STRING"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]
job_config = bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_APPEND")

client = bigquery.Client()
client.load_table_from_json(rows, TABLE, job_config=job_config).result()

# Reconcile: did everything the feed promised arrive in the warehouse in THIS run?
query = f"SELECT COUNT(*) AS n FROM `{TABLE}` WHERE loaded_at = TIMESTAMP('{loaded_at}')"
loaded = list(client.query(query).result())[0].n
total = client.get_table(TABLE).num_rows
print(f"Feed says:        {feed_count} earthquakes")
print(f"Loaded this run:  {loaded} rows")
print(f"Total raw rows:   {total} (all runs, duplicates included)")
print("MATCH" if loaded == feed_count else "MISMATCH - investigate before going further")