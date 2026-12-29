import argparse
import json
from math import exp, log
import re
from random import Random

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from xgboost.spark import SparkXGBRegressor, SparkXGBRegressorModel

parser = argparse.ArgumentParser()
mode = parser.add_mutually_exclusive_group(required=True)
mode.add_argument(
    "--load-saved-model",
    action="store_true",
    help="Load the model from HDFS instead of training it again.",
)
mode.add_argument(
    "--train",
    action="store_true",
    help="Train using fixed parameters without tuning.",
)
mode.add_argument(
    "--tune",
    action="store_true",
    help="Run parameter tuning, then train the final model.",
)
parser.add_argument(
    "--tuning-run-id",
    default="xgb-random-2017-v1",
    help="Stable ID for resuming this tuning search from HDFS checkpoints.",
)
args = parser.parse_args()
if not re.fullmatch(r"[A-Za-z0-9._-]+", args.tuning_run_id):
    parser.error("--tuning-run-id may contain only letters, numbers, '.', '_' and '-'")

spark = SparkSession.builder.appName("predict-demand-xgb").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir("hdfs://namenode:9000/tmp/xgb-checkpoints")

def check_worker_dependencies(_partition):
    import pandas
    import pyarrow
    import xgboost

    yield (pandas.__version__, pyarrow.__version__, xgboost.__version__)


worker_dependencies = (spark.sparkContext.parallelize([0, 1], 2)
    .mapPartitions(check_worker_dependencies)
    .collect())
print(f"Executor Python dependencies: {worker_dependencies}", flush=True)

MODEL_PATH = "hdfs://namenode:9000/data/models/taxi_demand_xgb_v2"
TUNING_PATH = "hdfs://namenode:9000/data/models/taxi_demand_xgb_tuning"
PRED_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_xgb"
WIDE_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_by_hour_xgb"
LONG_CSV_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_xgb_csv"
WIDE_CSV_PATH = "hdfs://namenode:9000/data/processed/predicted_demand_by_hour_xgb_csv"
ZONE_AVG_PATH = "hdfs://namenode:9000/data/models/taxi_demand_xgb_zone_avg"

# ----------------------------------------------------------------------
# Settings
# ----------------------------------------------------------------------
START_DATE = "2011-01-01"
END_DATE = "2020-01-01"    # exclusive upper bound
SPLIT_DATE = "2019-01-01"  # train before this date, test on/after it
ZONES = None               # e.g. [132, 138, 161, 237] to model selected pickup zones
FIXED_PARAMS = {
    "max_depth": 9,
    "learning_rate": 0.0583442398971208,
    "subsample": 0.8966201999039332,
    "colsample_bytree": 0.6979567415213905,
}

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

base_data = (grid
    .withColumn("hour", F.hour(local_ts).cast("double"))
    .withColumn("dow", (F.dayofweek(local_ts) - 1).cast("double"))
    .withColumn("lag_1h", F.lag("demand", 1).over(w))
    .withColumn("lag_24h", F.lag("demand", 24).over(w))
    .dropna())

feature_names = ["zone_avg", "PULocationID", "hour", "dow", "lag_1h", "lag_24h"]
assembler = VectorAssembler(inputCols=feature_names, outputCol="features")

def build_data(training_cutoff, save_zone_avg= False):
    cutoff = F.lit(training_cutoff).cast("timestamp")
    zone_avg = (base_data
        .filter(F.col("hour_ts") < cutoff)
        .groupBy("PULocationID")
        .agg(F.avg("demand").alias("zone_avg")))
    
    if save_zone_avg:
        zone_avg.write.mode("overwrite").parquet(ZONE_AVG_PATH)
        print(f"Saved zone averages to {ZONE_AVG_PATH}", flush=True)

    with_zone_avg = (base_data
        .join(zone_avg, "PULocationID", "left")
        .fillna(0, subset=["zone_avg"]))
    return assembler.transform(with_zone_avg)

data = build_data(SPLIT_DATE, save_zone_avg=True)

# ----------------------------------------------------------------------
# 4. Tune and train distributed XGBoost model
# ----------------------------------------------------------------------
def make_regressor(params):
    return SparkXGBRegressor(
        features_col="features",
        label_col="demand",
        num_workers=2,
        device="cpu",
        n_estimators=300,
        random_state=42,
        **params,
)

if args.load_saved_model:
    model = SparkXGBRegressorModel.load(MODEL_PATH)
    print(f"Loaded trained model from {MODEL_PATH}")
elif args.train:
    train = data.filter(F.col("hour_ts") < SPLIT_DATE)
    model = make_regressor(FIXED_PARAMS).fit(train)
    model.write().overwrite().save(MODEL_PATH)
    print(f"Saved trained model to {MODEL_PATH}", flush=True)
elif args.tune:
    # Tune on 2017, keeping the 2019 test period untouched.
    tuning_data = build_data("2017-01-01")
    train_df = tuning_data.filter(F.col("hour_ts") < "2017-01-01")
    valid_df = tuning_data.filter(
        (F.col("hour_ts") >= "2017-01-01") &
        (F.col("hour_ts") < "2018-01-01")
    )

    rng = Random(42)
    candidates = [
        {
            "max_depth": 6,
            "learning_rate": 0.3,
            "subsample": 1.0,
            "colsample_bytree": 1.0,
        },
    ]
    candidates.extend(
        {
            "max_depth": rng.randint(4, 10),
            "learning_rate": exp(rng.uniform(log(0.05), log(0.2))),
            "subsample": rng.uniform(0.6, 1.0),
            "colsample_bytree": rng.uniform(0.6, 1.0),
        }
        for _ in range(4)
    )

    evaluator = RegressionEvaluator(
        labelCol="demand", predictionCol="prediction", metricName="rmse"
    )

    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    checkpoint_root = Path(f"{TUNING_PATH}/{args.tuning_run_id}")
    checkpoint_fs = checkpoint_root.getFileSystem(hadoop_conf)
    checkpoint_fs.mkdirs(checkpoint_root)

    trial_results = []
    for trial, params in enumerate(candidates, start=1):
        trial_path = Path(checkpoint_root, f"trial-{trial:02d}")
        success_marker = Path(trial_path, "_SUCCESS")
        if checkpoint_fs.exists(success_marker):
            saved = spark.read.json(trial_path.toString()).first()
            saved_params = json.loads(saved["params_json"])
            if saved_params != params:
                raise RuntimeError(
                    f"Checkpoint for trial {trial} has different parameters; "
                    "use a new --tuning-run-id."
                )
            rmse = float(saved["rmse"])
            print(
                f"Resuming: trial {trial} already completed, RMSE={rmse:.3f}",
                flush=True,
            )
            trial_results.append((rmse, params))
            continue

        temp_path = Path(checkpoint_root, f".trial-{trial:02d}.tmp")
        if checkpoint_fs.exists(trial_path):
            checkpoint_fs.delete(trial_path, True)
        if checkpoint_fs.exists(temp_path):
            checkpoint_fs.delete(temp_path, True)

        print(f"Starting trial {trial}: params={params}", flush=True)
        trial_model = make_regressor(params).fit(train_df)
        predictions = (trial_model.transform(valid_df)
            .withColumn(
                "prediction",
                F.greatest(F.col("prediction"), F.lit(0.0))
            ))
        rmse = evaluator.evaluate(predictions)
        result = json.dumps({
            "trial": trial,
            "rmse": rmse,
            "params_json": json.dumps(params, sort_keys=True),
        })
        spark.sparkContext.parallelize([result], 1).saveAsTextFile(
            temp_path.toString()
        )
        if not checkpoint_fs.rename(temp_path, trial_path):
            raise RuntimeError(f"Could not commit HDFS checkpoint for trial {trial}")
        print(
            f"Trial {trial}: RMSE={rmse:.3f}; params={params}; "
            f"checkpoint={trial_path}",
            flush=True,
        )
        trial_results.append((rmse, params))

    best_rmse, best_params = min(trial_results, key=lambda result: result[0])
    print(f"Best validation RMSE: {best_rmse:.3f}", flush=True)
    print(f"Best parameters: {best_params}", flush=True)

    final_model_path = Path(checkpoint_root, "final-model")
    final_model_marker = Path(final_model_path, "_TUNING_COMPLETE")
    if checkpoint_fs.exists(final_model_marker):
        model = SparkXGBRegressorModel.load(final_model_path.toString())
        print("Resuming from completed final-model checkpoint.", flush=True)
    else:
        final_model_temp = Path(checkpoint_root, ".final-model.tmp")
        if checkpoint_fs.exists(final_model_path):
            checkpoint_fs.delete(final_model_path, True)
        if checkpoint_fs.exists(final_model_temp):
            checkpoint_fs.delete(final_model_temp, True)

        # Refit with the selected parameters on all pre-2019 training data.
        train = data.filter(F.col("hour_ts") < SPLIT_DATE)
        model = make_regressor(best_params).fit(train)
        model.write().save(final_model_temp.toString())
        checkpoint_fs.create(Path(final_model_temp, "_TUNING_COMPLETE")).close()
        if not checkpoint_fs.rename(final_model_temp, final_model_path):
            raise RuntimeError("Could not commit HDFS checkpoint for the final model")

    # Keep a durable tuned model checkpoint so a later restart need not retrain.
    model.write().overwrite().save(MODEL_PATH)
    print(f"Saved trained model to {MODEL_PATH}", flush=True)

# ----------------------------------------------------------------------
# 5. Evaluate and save predictions
# ----------------------------------------------------------------------
test_data = data.filter(F.col("hour_ts") >= SPLIT_DATE)
test_preds = (model.transform(test_data)
    .withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))
    .withColumn("split", F.lit("test")))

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

spark.stop()
