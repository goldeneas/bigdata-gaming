# Project for Big Data

URL for taxi data:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

## Run the XGBoost demand model

### Prerequisites

- `kubectl` is installed.
- You have a kubeconfig for the cluster and permission to use the `bd-gr-07` namespace. Keep the kubeconfig private; do not commit it.
- HBase, HDFS, and the Spark client are running in that namespace.
- The taxi data is loaded into HBase’s `taxis` table for March 2018.
- The Spark driver and executors have `xgboost==2.1.4` available. In the project cluster this is distributed through Spark’s `pydeps` archive.

If needed, point `kubectl` at your kubeconfig and select the cluster context:

```bash
export KUBECONFIG="/path/to/cluster-kubeconfig.yaml"
kubectl config use-context bd-gr-07-context
```

Confirm the context and Spark client are available:

```bash
kubectl config current-context
kubectl get pods -n bd-gr-07
```

### Submit the model

Run these commands from the repository root. The first copies the job into the Spark client pod. The second submits it to Spark. The additional executor memory overhead is needed for XGBoost’s CPU workers on this cluster.

```bash
kubectl exec -i -n bd-gr-07 deploy/spark-client -- \
  tee /tmp/predict_demand_xgb.py > /dev/null \
  < config/Spark/jobs/predict_demand_xgb.py

kubectl exec -it -n bd-gr-07 deploy/spark-client -- \
  spark-submit --conf spark.executor.memoryOverhead=2g \
  /tmp/predict_demand_xgb.py
```

The job reads March 2018 trip data from HBase, trains and evaluates the model, and prints evaluation metrics. Each run overwrites the previous XGBoost model and prediction outputs at these HDFS locations:

- Model: `/data/models/taxi_demand_xgb`
- Long-format predictions: `/data/processed/predicted_demand_xgb`
- Hourly-wide predictions: `/data/processed/predicted_demand_by_hour_xgb`

The job also writes two CSV exports under `/tmp` in the Spark client pod. Copy them to the repository before that pod is restarted.

### Save and analyze the CSV results

From the repository root, copy the CSVs into `models/` and run the analysis script:

```bash
SPARK_POD=$(kubectl get pods -n bd-gr-07 -l app=spark-client \
  -o jsonpath='{.items[0].metadata.name}')

kubectl cp -n bd-gr-07 \
  "$SPARK_POD:/tmp/predicted_demand_xgb.csv" \
  models/predicted_demand_xgb.csv

kubectl cp -n bd-gr-07 \
  "$SPARK_POD:/tmp/predicted_demand_by_hour_xgb.csv" \
  models/predicted_demand_by_hour_xgb.csv

python3 models/analyse_results.py xgb
```

The prediction CSVs are saved under `models/`. The analysis script creates these diagnostic reports under `models/xgb/`:

- `baseline_comparison_xgb.csv`
- `error_by_zone_xgb.csv`
- `error_by_hour_xgb.csv`
- `worst_misses_xgb.csv`

The local analysis step requires Python with `pandas` and `numpy` installed.
