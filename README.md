# Project for Big Data

A dashboard that predicts taxi demand at JFK Airport. It has two parts:

- **Taxi mode** shows drivers where and when passengers are expected.
- **Analytics** shows taxi companies the demand over the last 7 or 30 days.

It combines NYC yellow taxi trips with flights landing at JFK. There is no public live feed of the taxi trips, so past data is replayed as a live stream.

## How it works

1. Historical taxi trips are loaded directly into HBase.
2. Newer taxi trips and flights are replayed through Kafka and saved in HBase.
3. An XGBoost model, trained with Spark, predicts the pickups per taxi zone.
4. The backend (FastAPI and Spark) reads HBase, Kafka and the model, and caches results in Redis.
5. The frontend (React) shows the results.

Everything runs on Kubernetes.

## Repository structure and documentation

| Folder | Content | Documentation |
|---|---|---|
| `frontend/` | Dashboard | [README](frontend/README.md) |
| `src/backend/` | API and analytics | [README](src/backend/README.md) |
| `models/` | Demand model results and analysis | [README](models/README.md) |
| `pipeline/download_flight_data/` | Flight data download | [README](pipeline/download_flight_data/README.md) |
| `pipeline/loadscripts/` | Initial load into HBase | [README](pipeline/loadscripts/README.md) |
| `pipeline/streaming/` | Stream simulator | [README](pipeline/streaming/README.md) |
| `pipeline/converter/` | Conversion to Avro | [README](pipeline/converter/README.md) |
| `pipeline/common/` | Code shared by the pipeline scripts | [README](pipeline/common/README.md) |
| `config/` | Kubernetes files | [HBase and HDFS](config/hbase/setup-hbase.md), [Spark setup](config/spark/setup-spark.md), [Spark usage](config/spark/using-spark.md) |

## Data sources

- Taxi trips: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Flights: https://opensky-network.org/
