"""Indicateurs batch (Spark SQL), comparaison de 3 modèles, tuning du meilleur, sauvegarde."""
import json, sys
from itertools import product
sys.path.insert(0, "/app/batch")
from common import *
from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer, VectorAssembler, OneHotEncoder
from pyspark.ml.regression import LinearRegression, RandomForestRegressor, GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator

spark = SparkSession.builder.appName("taxi-train").getOrCreate()
data = (valid_features(spark.read.parquet(HDFS + "/raw"))
        .filter("fare_amount between 2.5 and 200 and pickup_datetime >= '2024-01-01' "
                "and pickup_datetime < '2024-02-01'")
        .dropDuplicates(["event_id"]).cache())
data.createOrReplaceTempView("trips")
to_pg(spark.sql("""SELECT hour(pickup_datetime) AS hour, count(*) AS trips, avg(fare_amount) AS avg_fare,
  avg(trip_distance) AS avg_distance FROM trips GROUP BY 1"""), "kpi_hourly", "overwrite")
to_pg(spark.sql("""SELECT cast(PULocationID AS int) AS zone_id, count(*) AS trips,
  avg(fare_amount) AS avg_fare FROM trips GROUP BY 1"""), "kpi_zones", "overwrite")

# Découpage temporel : aucun mélange entre passé et futur
train = data.filter("pickup_datetime < '2024-01-22'").cache()
val = data.filter("pickup_datetime >= '2024-01-22' and pickup_datetime < '2024-01-26'").cache()
test = data.filter("pickup_datetime >= '2024-01-26'").cache()
print("train/val/test:", train.count(), val.count(), test.count())

prep = SQLTransformer(statement="SELECT *, hour(to_timestamp(pickup_datetime)) AS hour, "
                      "dayofweek(to_timestamp(pickup_datetime)) AS dow FROM __THIS__")
base = NUM + ["hour", "dow"]

def pipeline(name, params):
    if name == "LinearRegression":
        ohe = OneHotEncoder(inputCols=["PULocationID", "DOLocationID"], outputCols=["pu", "do"],
                            handleInvalid="keep")
        cols = [c for c in base if "Location" not in c] + ["pu", "do"]
        model, stages = LinearRegression(labelCol="fare_amount", **params), [prep, ohe]
    else:
        cls = RandomForestRegressor if name == "RandomForest" else GBTRegressor
        cols, model, stages = base, cls(labelCol="fare_amount", seed=42, **params), [prep]
    return Pipeline(stages=stages + [VectorAssembler(inputCols=cols, outputCol="features"), model])

rows = []
def evaluate(pred, name, params, split):
    m = {k: RegressionEvaluator(labelCol="fare_amount", metricName=k).evaluate(pred)
         for k in ("rmse", "mae", "r2")}
    rows.append((name, json.dumps(params), split, m["rmse"], m["mae"], m["r2"]))
    print(rows[-1])
    return m["rmse"]

mean = train.agg(F.avg("fare_amount")).first()[0]
for split, df in (("validation", val), ("test", test)):
    evaluate(df.withColumn("prediction", F.lit(mean)), "Baseline (moyenne)", {}, split)

defaults = {"LinearRegression": {}, "RandomForest": {"numTrees": 20, "maxDepth": 8},
            "GBT": {"maxIter": 20, "maxDepth": 5}}
grids = {"LinearRegression": {"regParam": [0.01, 0.1], "elasticNetParam": [0.0, 0.5]},
         "RandomForest": {"numTrees": [30, 50], "maxDepth": [8, 10]},
         "GBT": {"maxIter": [30, 50], "maxDepth": [5, 7]}}
scores = {n: evaluate(pipeline(n, p).fit(train).transform(val), n, p, "validation")
          for n, p in defaults.items()}
best = min(scores, key=scores.get)

top = (float("inf"), None, None)
for values in product(*grids[best].values()):
    params = dict(zip(grids[best], values))
    fitted = pipeline(best, params).fit(train)
    score = evaluate(fitted.transform(val), best + " (tuning)", params, "validation")
    if score < top[0]:
        top = (score, fitted, params)

evaluate(top[1].transform(test), best + " (final)", top[2], "test")
top[1].write().overwrite().save(HDFS + "/models/v1")
to_pg(spark.createDataFrame(rows, "model string, params string, split string, rmse double, mae double, r2 double"),
      "metrics", "overwrite")
spark.stop()
