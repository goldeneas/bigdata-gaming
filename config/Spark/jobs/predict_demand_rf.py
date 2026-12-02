from pyspark.sql import SparkSession, Window, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

spark = SparkSession.builder.appName("predict-demand-rf").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir("hdfs://namenode:9000/tmp/rf-checkpoints")

# ----------------------------------------------------------------------
# Settings (start with 1 month to verify speed; expand later)
# ----------------------------------------------------------------------
START_DATE = "2018-03-01"
END_DATE   = "2018-04-01"   # exclusive upper bound
SPLIT_DATE = "2018-03-25"   # train before this date, test on/after it
ZONES      = None           # e.g. [132, 138, 161, 237] to model only specific pickup zones
OUT_DIR    = "/tmp/"        # writable scratch dir inside spark-client pod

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
            (F.col("tpep_pickup_datetime") <  END_DATE)))

if ZONES:
    trips = trips.filter(F.col("PULocationID").isin(ZONES))

# ----------------------------------------------------------------------
# 2. Demand = number of pickups per zone per hour
# ----------------------------------------------------------------------
counts = (trips
    .withColumn("hour_ts", F.date_trunc("hour", "tpep_pickup_datetime"))
    .groupBy("PULocationID", "hour_ts")
    .agg(F.count("*").alias("demand")))

# Fill in hours with zero pickups so lag features line up correctly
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
# 3. Features: hour, day of week, and recent demand in the same zone
# ----------------------------------------------------------------------
w = Window.partitionBy("PULocationID").orderBy("hour_ts")
local_ts = F.from_utc_timestamp("hour_ts", "America/New_York")

data = (grid
    .withColumn("hour", F.hour(local_ts).cast("double"))
    .withColumn("dow", (F.dayofweek(local_ts) - 1).cast("double"))   # 0=Sun ... 6=Sat
    .withColumn("zone", F.col("PULocationID").cast("string"))
    .withColumn("lag_1h",  F.lag("demand", 1).over(w))
    .withColumn("lag_24h", F.lag("demand", 24).over(w))
    .dropna())

# Time-based split (never shuffle time series data)
train = data.filter(F.col("hour_ts") <  SPLIT_DATE).cache()
test  = data.filter(F.col("hour_ts") >= SPLIT_DATE).cache()

# ----------------------------------------------------------------------
# 4. Pipeline: zone index -> assemble -> random forest
# ----------------------------------------------------------------------
zone_idx = StringIndexer(inputCol="zone", outputCol="zone_idx", handleInvalid="keep")
feature_names = ["zone_idx", "hour", "dow", "lag_1h", "lag_24h"]
assembler = VectorAssembler(inputCols=feature_names, outputCol="features")

rf = RandomForestRegressor(featuresCol="features", labelCol="demand",
                           numTrees=60, maxDepth=12,
                           maxBins=300,      # must be >= number of zones (260) + 1
                           cacheNodeIds=True,
                           checkpointInterval=10,
                           seed=42)

pipeline = Pipeline(stages=[zone_idx, assembler, rf])
model = pipeline.fit(train)

# ----------------------------------------------------------------------
# 5. Evaluate
# ----------------------------------------------------------------------
def report(name, df):
    p = model.transform(df)
    for metric in ("rmse", "mae", "r2"):
        val = RegressionEvaluator(labelCol="demand", predictionCol="prediction",
                                  metricName=metric).evaluate(p)
        print("%s %s: %f" % (name, metric, val))

report("Train", train)
report("Test ", test)

rfModel = model.stages[-1]
print("Feature importance (how much each input is used by the forest):")
for n, imp in zip(["zone", "hour", "day of week", "lag_1h", "lag_24h"],
                  rfModel.featureImportances.toArray()):
    print("  %-12s %.3f" % (n, imp))

# ----------------------------------------------------------------------
# 6. Hourly predictions for ALL zones together
# ----------------------------------------------------------------------
all_preds = (model.transform(data)
             .withColumn("split", F.when(F.col("hour_ts") >= SPLIT_DATE, "test")
                                   .otherwise("train")))

long_df = all_preds.select("hour_ts", "PULocationID",
                           F.round("prediction", 1).alias("predicted"),
                           F.col("demand").alias("actual"), "split")

zone_ids = sorted(r[0] for r in data.select("PULocationID").distinct().collect())
zone_cols = [str(z) for z in zone_ids]

wide_df = (long_df.groupBy("hour_ts")
           .pivot("PULocationID", zone_ids)
           .agg(F.first("predicted"))
           .orderBy("hour_ts"))
wide_df = wide_df.withColumn("all_zones_total", F.round(sum(F.col(c) for c in zone_cols), 1))

print("Predictions cover %d hours x %d zones" % (wide_df.count(), len(zone_ids)))

(wide_df.filter(F.col("hour_ts").between(f"{SPLIT_DATE} 00:00:00", f"{SPLIT_DATE} 23:00:00"))
        .select("hour_ts", "all_zones_total", *zone_cols[:8])
        .show(24, truncate=False))

print(f"Top 15 zones by predicted demand, {SPLIT_DATE} 18:00")
(long_df.filter(F.col("hour_ts") == f"{SPLIT_DATE} 18:00:00")
        .orderBy(F.desc("predicted")).show(15))

long_df.orderBy("hour_ts", "PULocationID").toPandas().to_csv(OUT_DIR + "predicted_demand_rf.csv", index=False)
wide_df.toPandas().to_csv(OUT_DIR + "predicted_demand_by_hour_rf.csv", index=False)
print("Saved /tmp/predicted_demand_rf.csv (long) and /tmp/predicted_demand_by_hour_rf.csv (wide)")

spark.stop()