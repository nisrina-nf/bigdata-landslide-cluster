import numpy as np
import pandas as pd

INPUT_CSV = "D:/coding/coding_7/big-data_landslide/glc_ready_cassandra.csv"
OUTPUT_CSV = "glc_ready_100x.csv"
SCALE = 100

print(f"Membaca {INPUT_CSV}...")
df_base = pd.read_csv(INPUT_CSV)
n_base = len(df_base)
print(f"Jumlah baris asli: {n_base:,}")

rng = np.random.default_rng(seed=42)
chunks = []

for copy_idx in range(SCALE):
    chunk = df_base.copy()
    if copy_idx > 0:
        # Buat event_id baru yang unik (offset jutaan per salinan)
        chunk["event_id"] = chunk["event_id"].astype("int64") + (copy_idx * 10_000_000)

        # Geser koordinat secara acak ±0.005 derajat (spatial jitter)
        lat_jitter = rng.uniform(-0.005, 0.005, size=n_base)
        lon_jitter = rng.uniform(-0.005, 0.005, size=n_base)
        chunk["latitude"] = (chunk["latitude"] + lat_jitter).clip(-90.0, 90.0).round(6)
        chunk["longitude"] = (chunk["longitude"] + lon_jitter).clip(-180.0, 180.0).round(6)

    chunks.append(chunk)

df_100x = pd.concat(chunks, ignore_index=True)
df_100x.to_csv(OUTPUT_CSV, index=False)
print(f"Selesai! Total baris: {len(df_100x):,} tersimpan di {OUTPUT_CSV}")