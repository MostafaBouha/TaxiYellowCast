"""Rejoue les courses NYC TLC dans le topic Kafka taxi-trips."""
import argparse, json, os, time
import pandas as pd, requests
from kafka import KafkaProducer
from sqlalchemy import create_engine

BASE = "https://d37ci6pzybj2s.cloudfront.net/"

def fetch(path):
    local = "/app/data/" + path.split("/")[-1]
    if not os.path.exists(local):
        print("Téléchargement", path)
        with requests.get(BASE + path, stream=True, timeout=120) as r:
            r.raise_for_status()
            with open(local + ".part", "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        os.rename(local + ".part", local)
    return local

a = argparse.ArgumentParser()
a.add_argument("--month", default="2024-01")
a.add_argument("--limit", type=int, default=200000)
a.add_argument("--rate", type=int, default=0, help="événements/s, 0 = sans limite")
args = a.parse_args()

engine = create_engine(f"postgresql://taxi:{os.environ['PGPASSWORD']}@postgres/taxi")
pd.read_csv(fetch("misc/taxi_zone_lookup.csv")).rename(columns=str.lower).to_sql(
    "zones", engine, if_exists="replace", index=False)

df = pd.read_parquet(fetch(f"trip-data/yellow_tripdata_{args.month}.parquet"), columns=[
    "tpep_pickup_datetime", "trip_distance", "passenger_count", "PULocationID",
    "DOLocationID", "RatecodeID", "fare_amount"])
df = df.sample(min(args.limit, len(df)), random_state=42).sort_values("tpep_pickup_datetime")
df["event_id"] = [f"{args.month}-{i}" for i in df.index]
df["pickup_datetime"] = df.pop("tpep_pickup_datetime").dt.strftime("%Y-%m-%d %H:%M:%S")

producer = KafkaProducer(bootstrap_servers="kafka:9092")
for n, line in enumerate(df.to_json(orient="records", lines=True).splitlines(), 1):
    event = json.loads(line)
    event["sent_at"] = time.time()
    producer.send("taxi-trips", json.dumps(event).encode())
    if args.rate:
        time.sleep(1 / args.rate)
    if n % 10000 == 0:
        print(n, "envoyés")
producer.flush()
print("Terminé :", len(df))
