# Spark 3.5.3 (no operator)

Driver runs in the `spark-client` pod (or in a Job pod for long runs), executors are pods created by Spark.
Data format in HDFS: Avro (`spark.read.format("avro")` / `df.write.format("avro")`).
Needs HDFS + HBase from `config/HBase` in the same namespace.

Startup order: ZooKeeper -> HDFS -> HBase -> Kafka -> Spark. Spark needs HDFS for its jars (`/apps/spark/jars`)
and event logs (`/spark-logs`, apps fail at start without it).

Why 3.5 and not 4.x: we would need a handwritten connector.

## Install

```bash
kubectl exec hdfs-cli -- hdfs dfs -mkdir -p /apps/spark/jars /spark-logs
./fetch-jars.sh                                   # Kafka, Avro, HBase connector jars -> HDFS
kubectl create configmap spark-jobs --from-file=jobs/ #kubectl create configmap spark-jobs, if configmap exists, use kubectl create configmap spark-jobs --from-file=jobs/ --dry-run=client -o yaml | kubectl apply -f - to update.
kubectl apply -f spark.yaml
```

## Use

```bash
kubectl exec -it deploy/spark-client -- pyspark                       # interactive
kubectl port-forward deploy/spark-client 4040:4040                    # Spark UI while a job runs
kubectl port-forward svc/spark-history 18080:18080                  # History Server (finished jobs)
```
## Long batch jobs (Kubernetes Job)

```bash
kubectl create -f batch-job.yaml                      # new run, unique name
kubectl get jobs; kubectl logs -f job/<name>
```
