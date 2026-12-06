import argparse

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from xgboost.spark import SparkXGBRegressor, SparkXGBRegressorModel

parser = argparse.ArgumentParser()
parser.add_argument(
    "--load-saved-model",
    action="store_true",
    help="Load the model from HDFS instead of training it again.",
)
args = parser.parse_args()

spark = SparkSession.builder.appName("predict-demand-xgb").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir("hdfs://namenode:9000/tmp/xgb-checkpoints")

MODEL_PATH = "hdfs://namenode:9000/data/models/taxi_demand_xgb"
PRED_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_xgb"
WIDE_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_by_hour_xgb"
LONG_CSV_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_xgb_csv"
WIDE_CSV_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_by_hour_xgb_csv"

# ----------------------------------------------------------------------
# Settings
# ----------------------------------------------------------------------
START_DATE = "2011-01-01"
END_DATE = "2020-01-01"    # exclusive upper bound
SPLIT_DATE = "2019-01-01"  # train before this date, test on/after it
ZONES = None               # e.g. [132, 138, 161, 237] to model selected pickup zones

# ----------------------------------------------------------------------
# 1. Load from HBase (bounded by rowkey prefix so HBase skips other months)
# ----------------------------------------------------------------------
opts = {
    "hbase.table": "taxis",
    "hbase.columns.mapping": (
        "rowkey STRING :key, "
        "PULocationID INT taxis:pu_zone, "
        "pickup_ms LONG taxis:pickup_ts"
    ),
    "hbase.spark.use.hbasecontext": "false",
}

raw = (spark.read
       .format("org.apache.hadoop.hbase.spark")
       .options(**opts)
       .option("hbase.spark.pushdown.columnfilter", "false")
       .load())

trips = (raw
    .filter((F.col("rowkey") >= START_DATE) & (F.col("rowkey") < END_DATE))
    .withColumn("tpep_pickup_datetime", F.to_timestamp(F.col("pickup_ms") / 1000.0))
    .filter(F.col("PULocationID").isNotNull())
    .filter((F.col("tpep_pickup_datetime") >= START_DATE) &
            (F.col("tpep_pickup_datetime") < END_DATE)))

if ZONES:
    trips = trips.filter(F.col("PULocationID").isin(ZONES))

# ----------------------------------------------------------------------
# 2. Demand = number of pickups per zone per hour
# ----------------------------------------------------------------------
counts = (trips
    .withColumn("hour_ts", F.date_trunc("hour", "tpep_pickup_datetime"))
    .groupBy("PULocationID", "hour_ts")
    .agg(F.count("*").alias("demand")))

zones = counts.select("PULocationID").distinct()
hours = (spark.range(1).select(
    F.explode(F.sequence(
        F.lit(START_DATE).cast("timestamp"),
        F.lit(END_DATE).cast("timestamp") - F.expr("interval 1 hour"),
        F.expr("interval 1 hour")
    )).alias("hour_ts")))

grid = (zones.crossJoin(hours)
        .join(counts, ["PULocationID", "hour_ts"], "left")
        .fillna(0, subset=["demand"]))

# ----------------------------------------------------------------------
# 3. Features: hour, day of week, recent demand, and training-only zone average
# ----------------------------------------------------------------------
w = Window.partitionBy("PULocationID").orderBy("hour_ts")
local_ts = F.from_utc_timestamp("hour_ts", "America/New_York")

data = (grid
    .withColumn("hour", F.hour(local_ts).cast("double"))
    .withColumn("dow", (F.dayofweek(local_ts) - 1).cast("double"))
    .withColumn("lag_1h", F.lag("demand", 1).over(w))
    .withColumn("lag_24h", F.lag("demand", 24).over(w))
    .dropna())

zone_avg = (data
    .filter(F.col("hour_ts") < SPLIT_DATE)
    .groupBy("PULocationID")
    .agg(F.avg("demand").alias("zone_avg")))

data = data.join(zone_avg, "PULocationID", "left").fillna(0, subset=["zone_avg"])
feature_names = ["zone_avg", "PULocationID", "hour", "dow", "lag_1h", "lag_24h"]
assembler = VectorAssembler(inputCols=feature_names, outputCol="features")
data = assembler.transform(data)

# ----------------------------------------------------------------------
# 4. Train distributed XGBoost model
# ----------------------------------------------------------------------
if args.load_saved_model:
    model = SparkXGBRegressorModel.load(MODEL_PATH)
    print(f"Loaded trained model from {MODEL_PATH}")
else:
    train = data.filter(F.col("hour_ts") < SPLIT_DATE).cache()
    regressor = SparkXGBRegressor(
        features_col="features",
        label_col="demand",
        num_workers=2,
        device="cpu",
        n_estimators=300,
        max_depth=8,
        learning_rate=0.1,
        subsample=0.8,
        colsample_bytree=0.8,
        random_state=42,
    )
    model = regressor.fit(train)
    train.unpersist()
    model.write().overwrite().save(MODEL_PATH)
    print(f"Saved trained model to {MODEL_PATH}")

# ----------------------------------------------------------------------
# 5. Evaluate and save predictions
# ----------------------------------------------------------------------
test_data = data.filter(F.col("hour_ts") >= SPLIT_DATE)
test_preds = (model.transform(test_data)
    .withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))
    .withColumn("split", F.lit("test"))
    .persist(StorageLevel.DISK_ONLY))

def report(name, df):
    evaluator = RegressionEvaluator(labelCol="demand", predictionCol="prediction")
    for metric in ("rmse", "mae", "r2"):
        val = evaluator.setMetricName(metric).evaluate(df)
        print("%s %s: %f" % (name, metric, val))

if not args.load_saved_model:
    report("Test ", test_preds)

booster = model.get_booster()
scores = booster.get_score(importance_type="gain")
print("Feature importance (gain):")
for i, name in enumerate(feature_names):
    print("  %-14s %.1f" % (name, scores.get(name, scores.get("f%d" % i, 0.0))))

long_df = test_preds.select("hour_ts", "PULocationID",
                            F.round("prediction", 1).alias("predicted"),
                            F.col("demand").alias("actual"), "split",
                            "lag_1h", "lag_24h")

print(f"Top 15 zones by predicted demand, {SPLIT_DATE} 18:00")
(long_df.filter(F.col("hour_ts") == f"{SPLIT_DATE} 18:00:00")
        .orderBy(F.desc("predicted"))
        .show(15))

long_df.write.mode("overwrite").parquet(PRED_PATH)
print(f"Saved predictions to {PRED_PATH}")
long_df.coalesce(1).write.mode("overwrite").option("header", True).csv(LONG_CSV_PATH)
print(f"Saved prediction CSV to {LONG_CSV_PATH}")

zone_ids = sorted(row[0] for row in test_preds.select("PULocationID").distinct().collect())
zone_columns = [str(zone_id) for zone_id in zone_ids]
wide_df = (long_df.groupBy("hour_ts")
           .pivot("PULocationID", zone_ids)
           .agg(F.first("predicted"))
           .orderBy("hour_ts"))
wide_df = wide_df.withColumn(
    "all_zones_total",
    F.round(sum(F.col(column) for column in zone_columns), 1)
)

wide_df.write.mode("overwrite").parquet(WIDE_PATH)
print(f"Saved wide predictions to {WIDE_PATH}")
wide_df.coalesce(1).write.mode("overwrite").option("header", True).csv(WIDE_CSV_PATH)
print(f"Saved hourly prediction CSV to {WIDE_CSV_PATH}")

test_preds.unpersist()
spark.stop()
