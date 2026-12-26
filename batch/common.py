"""Schéma, règles de nettoyage et connexions partagés par tous les jobs Spark."""
import os
from pyspark.sql import functions as F

HDFS = "hdfs://namenode:8020/taxi"
NUM = ["trip_distance", "passenger_count", "PULocationID", "DOLocationID", "RatecodeID"]
SCHEMA = ("event_id string, pickup_datetime string, sent_at double, fare_amount double, "
          + ", ".join(c + " double" for c in NUM))

def valid_features(df):
    """Filtres applicables à l'entraînement ET à l'inférence (la cible n'y figure pas)."""
    return (df.na.drop(subset=NUM + ["pickup_datetime"])
            .filter("trip_distance between 0.1 and 60 and passenger_count between 1 and 6 "
                    "and RatecodeID between 1 and 5 and PULocationID between 1 and 265 "
                    "and DOLocationID between 1 and 265"))

def read_kafka(spark, start):
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", "taxi-trips").option("startingOffsets", start)
           .option("failOnDataLoss", "false").option("maxOffsetsPerTrigger", 20000).load())
    return raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")

def to_pg(df, table, mode="append"):
    (df.write.format("jdbc").option("url", "jdbc:postgresql://postgres:5432/taxi")
     .option("dbtable", table).option("user", "taxi").option("password", os.environ["PGPASSWORD"])
     .option("driver", "org.postgresql.Driver").mode(mode).save())
