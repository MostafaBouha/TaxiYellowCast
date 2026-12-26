#!/bin/sh
# usage: submit.sh script.py nb_coeurs
exec /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
 --conf spark.cores.max=$2 --conf spark.executor.memory=1g --conf spark.jars.ivy=/tmp/ivy \
 --conf spark.sql.shuffle.partitions=8 \
 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 $1
