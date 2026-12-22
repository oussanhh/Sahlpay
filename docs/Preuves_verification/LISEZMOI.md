# Preuves de la ré-exécution du 22/12/2026

Plateforme reconstruite depuis le dépôt Git (`docker compose up -d --build`), sans modification de `docker-compose.yml` ni des Dockerfiles.

## Ordre d'exécution

| Étape | Commande | Log |
|---|---|---|
| Topic Kafka | `kafka-topics.sh --create --topic transactions --partitions 3` | — |
| Bucket + données | `mc mb local/lake`, puis `mc cp` de l'historique (50 000 lignes, `producer_recovery.py --seed 42`) et de `merchants.json` | `logs/minio_lake.txt` |
| Parties 1 à 3 | `submit.sh org.apache.hadoop:hadoop-aws:3.3.4 v1_batch.py` | `logs/v1_batch.log` |
| Producteur | `producer.py --mode kafka --rate 20 --late-rate 0.05 --late-minutes 15 --duplicate-rate 0.02 --seed 2026 --n 9000` | `logs/producer_extrait.log` |
| Parties 4 et 5 (3 min) | `submit.sh …hadoop-aws…,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 v2_stream.py full 180` | `logs/v2_full.log` |
| Gold Delta v0 | `submit.sh …hadoop-aws…,io.delta:delta-spark_2.12:3.2.1 v3_gold.py` | `logs/v3_gold_v0.log` |
| Reprise après 2 min d'arrêt | `v2_stream.py silver 90` (même checkpoint) | `logs/v2_restart.log` |
| Gold Delta v1 | `v3_gold.py` | `logs/v3_gold_v1.log` |
| Graphe | `submit.sh …hadoop-aws…,io.graphframes:graphframes-spark3_2.12:0.9.0-spark3.5 v4_graph.py build` | `logs/v4_build.log` |
| GraphX | `spark-shell --packages org.apache.hadoop:hadoop-aws:3.3.4 -i graphx_verif.scala` | `logs/graphx.log` |
| Comparaison + anomalies | `v4_graph.py compare` | `logs/v4_compare.log` |
| Consumer groups, offsets | `kafka-consumer-groups.sh --list`, `kafka-get-offsets.sh` | `logs/consumer_groups.txt` |

Captures : `captures/spark_master.png` et `captures/streaming.png` (6 requêtes actives), `jobs.png`, `executors.png`, `subgraph_verif.png`.

Écart volontaire par rapport aux notebooks : `spark.sql.shuffle.partitions=4` pour le streaming, au lieu de 200 par défaut.
