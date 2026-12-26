"""Génère des données SYNTHÉTIQUES au format TLC (pas les vraies données NYC).
Écrit dans /app/data : taxi_zone_lookup.csv, yellow_tripdata_2024-01.parquet, yellow_tripdata_2024-02.parquet.
Le producteur les trouve déjà présentes et ne télécharge rien. À signaler dans le rapport."""
import numpy as np, pandas as pd

OUT = "/app/data/"
rng = np.random.default_rng(42)

# Zones fictives (265) réparties en boroughs ; les noms sont génériques.
bounds = [(1, 60, "Manhattan"), (61, 120, "Brooklyn"), (121, 180, "Queens"), (181, 220, "Bronx"),
          (221, 245, "Staten Island"), (246, 265, "EWR")]
zones = [(i, next(b for lo, hi, b in bounds if lo <= i <= hi), f"Zone synthetique {i:03d}",
          "Yellow Zone" if i <= 60 else "Boro Zone") for i in range(1, 266)]
pd.DataFrame(zones, columns=["LocationID", "Borough", "Zone", "service_zone"]).to_csv(
    OUT + "taxi_zone_lookup.csv", index=False)

def month(start, days, n=300_000):
    ts = pd.Timestamp(start) + pd.to_timedelta(rng.integers(0, days * 86400, n), unit="s")
    hour = ts.hour.values
    # plus de courses en journée/soir qu'à 4 h du matin
    keep = rng.random(n) < np.where((hour >= 1) & (hour <= 5), 0.35, 1.0)
    ts = ts[keep]; n = len(ts); hour = ts.hour.values
    dist = np.clip(rng.lognormal(0.7, 0.85, n), 0.05, 80).round(2)
    rate = rng.choice([1, 2, 3, 4, 5, 99], n, p=[.92, .03, .005, .005, .01, .03])
    pu = rng.integers(1, 266, n); do = rng.integers(1, 266, n)
    fare = 3.0 + 3.6 * dist + 0.55 * (hour >= 20) + 1.0 * ((hour >= 16) & (hour < 20)) \
        + 0.4 * (pu <= 60) + rng.normal(0, 1.6, n)
    fare = np.where(rate == 2, 70.0 + rng.normal(0, 2, n), fare)
    fare = np.where(rate == 3, 85.0 + rng.normal(0, 5, n), fare)
    fare = np.round(np.clip(fare, 3.0, 200), 2)
    pax = rng.choice([1, 2, 3, 4, 5, 6, 0], n, p=[.7, .15, .05, .03, .03, .02, .02]).astype(float)
    pax[rng.random(n) < 0.03] = np.nan
    return pd.DataFrame({"tpep_pickup_datetime": ts, "trip_distance": dist, "passenger_count": pax,
                         "PULocationID": pu, "DOLocationID": do, "RatecodeID": rate.astype(float),
                         "fare_amount": fare})

month("2024-01-01", 31).to_parquet(OUT + "yellow_tripdata_2024-01.parquet", index=False)
month("2024-02-01", 29).to_parquet(OUT + "yellow_tripdata_2024-02.parquet", index=False)
print("OK : données synthétiques écrites dans", OUT)
