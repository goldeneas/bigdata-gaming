#!/usr/bin/env bash
# Builds packages from requirements-spark.txt and puts them into HDFS as /apps/spark/python/pydeps.tgz.
set -euo pipefail
KNS=${NS:+-n $NS}
DIR=$(mktemp -d)
pip install --quiet --no-warn-conflicts --target "$DIR/pydeps" \
  --platform manylinux2014_x86_64 --python-version 3.8 --implementation cp --only-binary=:all: \
  -r requirements-spark.txt
tar czf "$DIR/pydeps.tgz" -C "$DIR/pydeps" .
kubectl $KNS exec hdfs-cli -- hdfs dfs -mkdir -p /apps/spark/python
kubectl $KNS exec -i hdfs-cli -- hdfs dfs -put -f - /apps/spark/python/pydeps.tgz < "$DIR/pydeps.tgz"
kubectl $KNS exec hdfs-cli -- hdfs dfs -ls -h /apps/spark/python
rm -rf "$DIR"
