#!/bin/sh
# Lance un script de verification dans le conteneur Jupyter (Driver) sur le cluster Spark.
# Usage, depuis la racine du depot (la ou se trouve .env) :
#   docker cp scripts/. sahlpay-jupyter:/tmp/verif/
#   sh scripts/submit.sh PACKAGES script.py [arguments]
# Exemple : sh scripts/submit.sh org.apache.hadoop:hadoop-aws:3.3.4 v1_batch.py
# Les identifiants MinIO sont lus dans .env (--env-file) et ne sont jamais ecrits dans les scripts.
export MSYS_NO_PATHCONV=1
PK="$1"; shift
docker exec --env-file "${ENV_FILE:-.env}" -w /tmp/verif sahlpay-jupyter \
  spark-submit --master spark://spark-master:7077 \
  --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 \
  --conf spark.jars.ivy=/home/jovyan/.ivy2 \
  --packages "$PK" "$@"
