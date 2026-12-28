## Usage examples

Interactive PySpark (the `spark` session is ready; executors start as pods on the first action):

```bash
kubectl exec -it deploy/spark-client -- pyspark
```

```python
# HDFS (Avro)
df = spark.read.format("avro").load("hdfs://namenode:9000/data/raw/taxis")
df.printSchema(); df.limit(10).show()
df.groupBy("pickup_zone").count().write.format("avro").mode("overwrite") \
  .save("hdfs://namenode:9000/data/processed/zone_counts")

# HBase (hbase-spark connector) - values as STRING keep them readable in hbase shell / happybase
opts = {"hbase.table": "trip_stats",
        "hbase.columns.mapping": "zone STRING :key, trips STRING s:trips",
        "hbase.spark.use.hbasecontext": "false"}
result.write.format("org.apache.hadoop.hbase.spark").options(**opts).save()          # table must exist
spark.read.format("org.apache.hadoop.hbase.spark").options(**opts) \
  .option("hbase.spark.pushdown.columnfilter", "false").load().show()

# Kafka (batch read of a topic)
spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka-cluster-kafka-bootstrap:9092") \
  .option("subscribe", "taxis").option("startingOffsets", "earliest").load() \
  .selectExpr("CAST(key AS STRING)", "value", "timestamp").show(5)
```

Run a script (quick iteration without updating the `spark-jobs` ConfigMap):

```bash
kubectl exec -i deploy/spark-client -- tee /tmp/my_job.py > /dev/null < jobs/my_job.py
kubectl exec -it deploy/spark-client -- spark-submit /tmp/my_job.py [args]
kubectl port-forward deploy/spark-client 4040:4040      # Spark UI while the script runs as a lookup
kubectl port-forward svc/spark-history 18080:18080      # history of finished runs (logs and such)
```

Long jobs (hours): add the script to `jobs/`, update the ConfigMap (#kubectl create configmap spark-jobs, if configmap exists, use kubectl create configmap spark-jobs --from-file=jobs/ --dry-run=client -o yaml | kubectl apply -f - to update.), copy `batch-job.yaml` with your script and resources,
then `kubectl create -f <your-job>.yaml` and `kubectl logs -f job/<name>`.

XGBoost demand model:

The Spark driver and executor Python workers need `xgboost==2.1.4`, pandas, and PyArrow. Reuse the cluster's existing `/apps/spark/python/pydeps.tgz` archive; previous Spark runs fetched it successfully. Confirm it is present:

```bash
kubectl exec -n bd-gr-07 hdfs-cli -- \
  hdfs dfs -ls -h /apps/spark/python/pydeps.tgz
```

Spark distributes the archive to executor working directories and sets their `PYTHONPATH`. The tuning script also does a small executor-side import check before reading the training data, so a missing package fails quickly instead of after hours of preprocessing.

Run the tuning driver as a Kubernetes Job rather than inside the `spark-client` deployment. Each completed trial score and the final tuned model are checkpointed in HDFS, so a failed Job can be recreated with the same tuning run ID and skip completed trials.

From the repository root, set the cluster context, apply the Spark configuration and cleanup permissions (Spark bulk-deletes executor pods, services, ConfigMaps, and PVCs), and update the `spark-jobs` ConfigMap with the current script:

```bash
export KUBECONFIG="/path/to/your/kubeconfig.yaml"
kubectl config current-context
kubectl apply -n bd-gr-07 -f config/Spark/spark.yaml
kubectl create configmap spark-jobs --from-file=config/Spark/jobs/ --dry-run=client -o yaml | kubectl apply -n bd-gr-07 -f -
```

Confirm the context is `bd-gr-07-context`, then create the tuning Job:

```bash
JOB=$(kubectl create -n bd-gr-07 -f config/Spark/xgb-tuning-job.yaml -o jsonpath='{.metadata.name}')
echo "Created $JOB"
kubectl get jobs -n bd-gr-07 -l app=xgb-tuning
kubectl logs -n bd-gr-07 -f "job/$JOB"
```

The search evaluates the XGBoost defaults plus four random candidates on 2017, then fits the selected settings on all data before 2019 and evaluates/exports 2019 predictions. It runs up to six model fits and can take a long time. Check logs for `Trial N` and `Best parameters`. The Job retries once automatically. If it ultimately fails, create a new Job from the same manifest; it uses `xgb-random-2017-v1` and resumes from HDFS checkpoints. Do not start a second Job while one with this run ID is active. Use a new run ID in the manifest if you change the candidate search or data.

The tuned model is saved to `/data/models/taxi_demand_xgb` in HDFS. Spark's default is four one-core executors for submissions from `spark-client`, so future saved-model inference runs can use four executor task slots. This changes the default for other `spark-client` Spark submissions too; the tuning Job manifest explicitly sets two executors and is unchanged.

Apply the updated Spark config and restart `spark-client` once so its startup-copied `spark-defaults.conf` picks up the new default:

```bash
kubectl apply -n bd-gr-07 -f config/Spark/spark.yaml
kubectl rollout restart deployment/spark-client -n bd-gr-07
kubectl rollout status deployment/spark-client -n bd-gr-07
```

Then reuse the saved model without tuning or retraining:

```bash
kubectl exec -i -n bd-gr-07 deploy/spark-client -- tee /tmp/predict_demand_xgb.py > /dev/null < config/Spark/jobs/predict_demand_xgb.py
kubectl exec -n bd-gr-07 deploy/spark-client -- spark-submit \
  --conf spark.executor.memoryOverhead=2g \
  /tmp/predict_demand_xgb.py --load-saved-model
```

Both modes write test-period Parquet predictions and CSV export directories to HDFS. The CSV exports avoid collecting the full result into driver memory. Download the single-part CSVs and generate diagnostics:

```bash
kubectl exec -n bd-gr-07 hdfs-cli -- hdfs dfs -getmerge /data/processed/predicted_demand_xgb_csv /tmp/predicted_demand_xgb.csv
kubectl exec -n bd-gr-07 hdfs-cli -- hdfs dfs -getmerge /data/processed/predicted_demand_by_hour_xgb_csv /tmp/predicted_demand_by_hour_xgb.csv
kubectl cp -n bd-gr-07 hdfs-cli:/tmp/predicted_demand_xgb.csv models/predicted_demand_xgb.csv
kubectl cp -n bd-gr-07 hdfs-cli:/tmp/predicted_demand_by_hour_xgb.csv models/predicted_demand_by_hour_xgb.csv
python3 models/analyse_results.py xgb
```

The generated reports are saved under `models/xgb/`. The long CSV includes the lag features required for baseline analysis of a test-only export.

HBase directly:

```bash
kubectl exec -i hbase-master-0 -- env HBASE_HEAPSIZE=256m hbase shell -n <<'EOF'
list
create 'trip_stats', 's'
scan 'trip_stats', {LIMIT => 5}
get 'taxis', '<row key>'
EOF
```

```python
# from your machine: kubectl port-forward svc/hbase-thrift 9090:9090, pip install happybase
import happybase
t = happybase.Connection("localhost", 9090).table("trip_stats")
for key, data in t.scan(limit=5): print(key, data)
```

this is for deleting old pvcs, cosmetics mostly
`kubectl delete pvc -l spark-app-selector --wait=false`.