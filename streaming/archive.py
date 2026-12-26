"""Voie froide : Kafka -> HDFS (Parquet)."""
import sys
sys.path.insert(0, "/app/batch")
from common import *
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("taxi-archive").getOrCreate()
(read_kafka(spark, "earliest").writeStream.format("parquet").option("path", HDFS + "/raw")
 .option("checkpointLocation", HDFS + "/chk/archive").trigger(processingTime="30 seconds")
 .start().awaitTermination())
