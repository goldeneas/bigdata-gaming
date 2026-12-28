from pyspark.sql import SparkSession, functions as F
from pyspark.ml.evaluation import RegressionEvaluator

spark = SparkSession.builder.appName("compare-rf-xgb").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

rf = spark.read.parquet("hdfs://namenode:9000/data/processed/predicted_demand_rf")
xgb = spark.read.parquet("hdfs://namenode:9000/data/processed/predicted_demand_xgb")

print(f"Row counts -> RF: {rf.count():,} | XGBoost: {xgb.count():,}")

# 1. Overall 2019 Test Metrics
print("\n=== Overall 2019 Test Metrics ===")
for name, df in [("Random Forest", rf), ("XGBoost", xgb)]:
    ev = RegressionEvaluator(labelCol="actual", predictionCol="predicted")
    metrics = {m.upper(): round(ev.setMetricName(m).evaluate(df), 4) for m in ("rmse", "mae", "r2")}
    print(f"{name:<15} -> RMSE: {metrics['RMSE']} | MAE: {metrics['MAE']} | R2: {metrics['R2']}")

# 2. Head-to-head error comparison per zone-hour
joined = (rf.alias("rf")
    .join(xgb.alias("xgb"), ["hour_ts", "PULocationID"], "inner")
    .select(
        "hour_ts",
        "PULocationID",
        F.col("rf.actual").alias("actual"),
        F.col("rf.predicted").alias("rf_pred"),
        F.col("xgb.predicted").alias("xgb_pred"),
        F.abs(F.col("rf.predicted") - F.col("rf.actual")).alias("rf_err"),
        F.abs(F.col("xgb.predicted") - F.col("xgb.actual")).alias("xgb_err"),
    ))

print("\n=== Top 10 Busiest Zones: Average Absolute Error (MAE) ===")
(joined.groupBy("PULocationID")
    .agg(
        F.round(F.avg("actual"), 1).alias("avg_demand"),
        F.round(F.avg("rf_err"), 2).alias("rf_mae"),
        F.round(F.avg("xgb_err"), 2).alias("xgb_mae"),
    )
    .orderBy(F.desc("avg_demand"))
    .show(10, truncate=False))

try:
    spark.stop()
except Exception:
    pass