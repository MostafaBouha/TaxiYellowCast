"""Voie chaude : Kafka -> modèle Spark ML -> PostgreSQL."""
import sys
sys.path.insert(0, "/app/batch")
from common import *
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

spark = SparkSession.builder.appName("taxi-predict").getOrCreate()
model = PipelineModel.load(HDFS + "/models/v1")

def write(batch, batch_id):
    out = batch.select("event_id", "pickup_datetime", "trip_distance",
                       F.col("PULocationID").cast("int").alias("pu"),
                       F.col("DOLocationID").cast("int").alias("do_id"),
                       "fare_amount", "prediction", "sent_at",
                       F.current_timestamp().cast("double").alias("processed_at"))
    to_pg(out, "predictions")

(model.transform(valid_features(read_kafka(spark, "latest"))).writeStream.foreachBatch(write)
 .option("checkpointLocation", HDFS + "/chk/predict").trigger(processingTime="3 seconds")
 .start().awaitTermination())
