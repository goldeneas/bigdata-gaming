## Developer examples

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