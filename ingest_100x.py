import json
import subprocess
import time
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import ConsistencyLevel

CSV_100X = "D:/coding/coding_7/big-data_landslide/glc_ready_100x.csv"
PARQUET_100X = "D:/coding/coding_7/big-data_landslide/glc_baseline_100x.parquet"
ES_URL = "http://localhost:9200"
ES_INDEX = "global_landslide_catalog"

# ---------------- 1. HDFS + PARQUET (100x) ----------------
print("\n[1/3] Konversi 100x ke Parquet & Upload ke HDFS...")
t0 = time.time()
df_full = pd.read_csv(CSV_100X)
pq.write_table(pa.Table.from_pandas(df_full), PARQUET_100X, compression="SNAPPY")
subprocess.run(["docker", "cp", PARQUET_100X, "glc-hdfs-namenode:/tmp/glc_baseline.parquet"], check=True)
subprocess.run(["docker", "exec", "glc-hdfs-namenode", "hdfs", "dfs", "-put", "-f", "/tmp/glc_baseline.parquet", "/glc_data/glc_baseline.parquet"], check=True)
print(f"Selesai HDFS+Parquet dalam {time.time() - t0:.2f} detik")
del df_full  # Bebaskan RAM

# ---------------- 2. APACHE CASSANDRA (100x) ----------------
print("\n[2/3] Fast Ingestion ke Apache Cassandra...")
t0 = time.time()
cluster = Cluster(["127.0.0.1"], port=9042)
session = cluster.connect("glc_disaster_ks")
session.default_timeout = 60

insert_stmt = session.prepare("""
    INSERT INTO landslide_events (
        country_code, event_year, event_date, event_id,
        event_title, event_description, notes,
        landslide_category, longitude, latitude
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""")
insert_stmt.consistency_level = ConsistencyLevel.ONE

total_cass = 0
for chunk in pd.read_csv(CSV_100X, chunksize=50_000):
    chunk["event_date"] = pd.to_datetime(chunk["event_date"], utc=True).dt.tz_localize(None)
    chunk = chunk.fillna({"event_title": "", "event_description": "", "notes": "", "landslide_category": "", "country_code": "UNK"})
    params = list(chunk[[
        "country_code", "event_year", "event_date", "event_id",
        "event_title", "event_description", "notes",
        "landslide_category", "longitude", "latitude"
    ]].itertuples(index=False, name=None))

    execute_concurrent_with_args(session, insert_stmt, params, concurrency=100)
    total_cass += len(params)
    print(f"  Cassandra masuk: {total_cass:,} baris...")

session.shutdown()
cluster.shutdown()
print(f"Selesai Cassandra dalam {time.time() - t0:.2f} detik")

# ---------------- 3. ELASTICSEARCH BULK API (100x) ----------------
print("\n[3/3] Fast Bulk Ingestion ke Elasticsearch...")
t0 = time.time()
# Matikan refresh sementara untuk mempercepat indexing
requests.put(f"{ES_URL}/{ES_INDEX}/_settings", json={"index": {"refresh_interval": "-1"}})

total_es = 0
for chunk in pd.read_csv(CSV_100X, chunksize=2_500):
    chunk = chunk.fillna("")
    lines = []
    for row in chunk.to_dict(orient="records"):
        meta = {"index": {"_index": ES_INDEX, "_id": str(int(row["event_id"]))}}
        doc = {
            "country_code": row["country_code"],
            "event_year": int(row["event_year"]),
            "event_date": row["event_date"],
            "event_id": int(row["event_id"]),
            "event_title": row["event_title"],
            "event_description": row["event_description"],
            "notes": row["notes"],
            "landslide_category": row["landslide_category"],
            "longitude": float(row["longitude"]) if row["longitude"] != "" else None,
            "latitude": float(row["latitude"]) if row["latitude"] != "" else None,
            "geo_point": {
                "lat": float(row["latitude"]),
                "lon": float(row["longitude"])
            } if row["latitude"] != "" and row["longitude"] != "" else None
        }
        lines.append(json.dumps(meta))
        lines.append(json.dumps(doc))

    payload = "\n".join(lines) + "\n"
    resp = requests.post(f"{ES_URL}/_bulk", data=payload, headers={"Content-Type": "application/x-ndjson"}, timeout=120)
    resp.raise_for_status()
    total_es += len(chunk)
    if total_es % 50_000 == 0:
        print(f"  Elasticsearch masuk: {total_es:,} dokumen...")

# Kembalikan refresh_interval & paksa refresh
requests.put(f"{ES_URL}/{ES_INDEX}/_settings", json={"index": {"refresh_interval": "5s"}})
requests.post(f"{ES_URL}/{ES_INDEX}/_refresh")
print(f"Selesai Elasticsearch dalam {time.time() - t0:.2f} detik")