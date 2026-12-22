"""Verification Parties 4 et 5 : Kafka -> Structured Streaming -> Bronze / Silver / fenetres.

Usage : v2_stream.py full SECONDES     (toutes les requetes, comme le notebook 02)
        v2_stream.py silver SECONDES   (requete Silver seule : test de reprise sur checkpoint)
La logique (schema, watermark, dedoublonnage, jointure, fenetres) reprend celle du notebook 02.
"""
import json
import sys
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from common import session, banner

mode, seconds = sys.argv[1], int(sys.argv[2])
spark = session(f"SahlPay-Verif-Streaming-{mode}", {"spark.sql.shuffle.partitions": "4"})
L = "s3a://lake/"
schema = StructType([StructField(c, StringType(), True) for c in
                     ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city", "channel", "status"]]
                    + [StructField("amount_mad", DoubleType(), True), StructField("event_time", StringType(), True)])


def kafka_source():
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "transactions")
            .option("startingOffsets", "earliest")
            .load())


def parsed():
    return (kafka_source()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
            .select("d.*")
            .withColumn("event_time", F.to_timestamp("event_time")))


merchants = spark.read.option("multiline", "true").json(L + "bronze/reference/merchants.json")


def silver_stream():
    return (parsed()
            .withWatermark("event_time", "10 minutes")
            .dropDuplicates(["tx_id", "status"])
            .alias("t")
            .join(merchants.alias("m"), F.col("t.payee_id") == F.col("m.merchant_id"), "left")
            .select("t.*", F.col("m.merchant_name").alias("merchant_name"),
                    F.col("m.category").alias("merchant_category"), F.col("m.city").alias("merchant_city"))
            .withColumn("amount_band", F.when(F.col("amount_mad") < 50, "micro")
                        .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve"))
            .withColumn("date", F.to_date("event_time")))


queries = {}
banner(f"DEMARRAGE DES REQUETES ({mode}, {seconds} s)")
if mode == "full":
    queries["bronze"] = (kafka_source()
                         .select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                                 "topic", "partition", "offset", "timestamp")
                         .writeStream.queryName("bronze").format("json")
                         .option("path", L + "bronze/transactions_raw/")
                         .option("checkpointLocation", L + "checkpoints/transactions_raw/")
                         .trigger(processingTime="5 seconds").start())
    queries["ville_statut"] = (parsed().groupBy("city", "status").count()
                               .writeStream.queryName("ville_statut").format("console")
                               .outputMode("complete").option("numRows", 60).option("truncate", "false")
                               .trigger(processingTime="10 seconds").start())
queries["silver"] = (silver_stream().writeStream.queryName("silver").format("parquet").outputMode("append")
                     .option("path", L + "silver/transactions_clean/")
                     .option("checkpointLocation", L + "checkpoints/silver_transactions_clean/")
                     .partitionBy("city", "date").trigger(processingTime="10 seconds").start())
if mode == "full":
    base = parsed().withWatermark("event_time", "10 minutes")
    tumbling = (base.groupBy(F.window("event_time", "10 minutes"), "city")
                .agg(F.count("*").alias("transaction_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"))
                .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                        "city", "transaction_count", "total_amount_mad"))
    sliding = (base.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
               .agg(F.count("*").alias("total_transactions"),
                    F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected_transactions"))
               .withColumn("rejection_rate", F.round(F.col("rejected_transactions") / F.col("total_transactions") * 100, 2))
               .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                       "city", "total_transactions", "rejected_transactions", "rejection_rate"))
    sess = (base.groupBy("device_id", F.session_window("event_time", "5 minutes"))
            .agg(F.count("*").alias("transaction_count"))
            .select("device_id", F.col("session_window.start").alias("session_start"),
                    F.col("session_window.end").alias("session_end"),
                    F.round((F.col("session_window.end").cast("long") - F.col("session_window.start").cast("long")) / 60, 2)
                    .alias("session_duration_minutes"), "transaction_count"))
    for name, q in (("tumbling", tumbling), ("sliding", sliding), ("session", sess)):
        queries[name] = (q.writeStream.queryName(name).format("console").outputMode("append")
                         .option("numRows", 25).option("truncate", "false")
                         .option("checkpointLocation", L + f"checkpoints/window_{name}/")
                         .trigger(processingTime="10 seconds").start())

for n, q in queries.items():
    print(f"{n:<13} id={q.id} runId={q.runId}")

seen = set()
progress = {n: [] for n in queries}
plog = open(f"/tmp/verif/progress_{mode}_{int(time.time())}.jsonl", "w")


def collect(final=False):
    for n, q in queries.items():
        for p in q.recentProgress:
            key = (n, p["batchId"], p["timestamp"])
            if key in seen:
                continue
            seen.add(key)
            progress[n].append(p)
            plog.write(json.dumps({"query": n, **p}) + "\n")
            if p["numInputRows"] == 0 and any(x["batchId"] == p["batchId"] for x in progress[n][:-1]):
                continue
            ops = p.get("stateOperators", [])
            drop_wm = sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)
            drop_dup = sum(o.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for o in ops)
            src = p["sources"][0]
            print(f"[{n:<12}] batch {p['batchId']:>3} | lignes {p['numInputRows']:>4} | "
                  f"watermark {p.get('eventTime', {}).get('watermark', '-')} | rejet watermark {drop_wm} | "
                  f"doublons ecartes {drop_dup} | start {json.dumps(src['startOffset'])} -> end {json.dumps(src['endOffset'])} | "
                  f"{p['durationMs'].get('triggerExecution', 0)} ms")


t_end = time.time() + seconds
while time.time() < t_end:
    time.sleep(5)
    collect()
    for n, q in queries.items():
        if q.exception() is not None:
            print("EXCEPTION", n, q.exception())
collect()

banner("ETAT AVANT ARRET")
for n, q in queries.items():
    print(f"{n:<13} active={q.isActive} exception={q.exception()} statut={q.status['message']}")
for q in queries.values():
    q.stop()
collect(True)
plog.close()

banner("SYNTHESE PAR REQUETE")
last_end = {}
for n, ps in progress.items():
    rows = sum(p["numInputRows"] for p in ps)
    drop_wm = sum(o.get("numRowsDroppedByWatermark", 0) for p in ps for o in p.get("stateOperators", []))
    drop_dup = sum(o.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for p in ps for o in p.get("stateOperators", []))
    batches = sorted({p["batchId"] for p in ps})
    first_start = ps[0]["sources"][0]["startOffset"] if ps else None
    last_end[n] = ps[-1]["sources"][0]["endOffset"] if ps else None
    print(f"{n:<13} batches {batches[0] if batches else '-'}..{batches[-1] if batches else '-'} | lignes lues {rows} | "
          f"rejet watermark {drop_wm} | doublons ecartes {drop_dup} | premier start {json.dumps(first_start)} | "
          f"dernier end {json.dumps(last_end[n])}")

banner("CONTROLE SILVER / KAFKA")
silver = spark.read.parquet(L + "silver/transactions_clean/")
s_count = silver.count()
dups = silver.groupBy("tx_id", "status").count().filter("count > 1").count()
print("Lignes Silver :", s_count)
print("Couples (tx_id, status) en double dans Silver :", dups)
print("Lignes Silver sans montant :", silver.filter(F.col("amount_mad").isNull()).count())
silver.groupBy("status").count().orderBy("status").show()
end = last_end.get("silver")
if end:
    k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092").option("subscribe", "transactions")
         .option("startingOffsets", "earliest").option("endingOffsets", json.dumps(end)).load()
         .select(F.from_json(F.col("value").cast("string"), schema).alias("d")).select("d.*"))
    print("Messages Kafka jusqu'aux offsets commites par Silver :", k.count(), end)
    print("Couples (tx_id, status) distincts dans ces messages :", k.select("tx_id", "status").distinct().count())
    missing = k.select("tx_id", "status").distinct().join(silver.select("tx_id", "status"), ["tx_id", "status"], "left_anti")
    extra = silver.select("tx_id", "status").join(k.select("tx_id", "status").distinct(), ["tx_id", "status"], "left_anti")
    print("Couples Kafka absents de Silver :", missing.count(), "| couples Silver absents de Kafka :", extra.count())
spark.stop()
