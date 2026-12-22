"""Verification Parties 1 a 3 : cluster, RDD, DataFrame, Spark SQL, jointure, UDF, Parquet, temps."""
import json
import platform
import time
from operator import add

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from common import session, banner

spark = session("SahlPay-Verif-Batch")
sc = spark.sparkContext
HIST = "s3a://lake/bronze/history/transactions_history.jsonl"
REF = "s3a://lake/bronze/reference/merchants.json"

banner("PARTIE 1 - CLUSTER")
print("Spark :", spark.version)
print("Hadoop :", sc._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
print("Python driver :", platform.python_version())
print("Master :", sc.master)
print("Application :", sc.appName, sc.applicationId)
print("defaultParallelism :", sc.defaultParallelism)
ems = sc._jsc.sc().getExecutorMemoryStatus()
print("Blocs memoire (driver + executors) :", ems.size())
print("Python executors :", sorted(set(sc.parallelize(range(8), 8).map(lambda _: __import__("platform").python_version()).collect())))
print("Hotes executors :", sorted(set(sc.parallelize(range(40), 8).map(lambda _: __import__("socket").gethostname()).collect())))

banner("PARTIE 2 - RDD")
t0 = time.time()
rdd = sc.textFile(HIST).map(json.loads)
print("Partitions du RDD :", rdd.getNumPartitions())
print("Lignes :", rdd.count())
print("tx_id distincts :", rdd.map(lambda t: t["tx_id"]).distinct().count())
completed = rdd.filter(lambda t: t["status"] == "COMPLETED").cache()
print("COMPLETED :", completed.count())
print("COMPLETED distinctes (tx_id) :", completed.map(lambda t: t["tx_id"]).distinct().count())

by_city = (completed.map(lambda t: (t["city"], (t["amount_mad"], 1)))
           .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
           .mapValues(lambda v: (round(v[0], 2), round(v[0] / v[1], 2), v[1])))
print("\nVille | total COMPLETED (MAD) | moyenne | nb")
for city, (tot, avg, n) in sorted(by_city.collect(), key=lambda x: -x[1][0]):
    print(f"{city:<11} {tot:>12,.2f} {avg:>8.2f} {n:>6}")

p2m = completed.filter(lambda t: t["type"] == "P2M")
print("\nTop 5 commercants par MONTANT :",
      [(m, round(v, 2)) for m, v in p2m.map(lambda t: (t["payee_id"], t["amount_mad"])).reduceByKey(add)
       .takeOrdered(5, key=lambda x: -x[1])])
print("Top 5 commercants par NOMBRE de paiements valides (cahier) :",
      p2m.map(lambda t: (t["payee_id"], 1)).reduceByKey(add).takeOrdered(5, key=lambda x: (-x[1], x[0])))
print("\nLineage (toDebugString) :")
print(by_city.toDebugString().decode())

banner("PARTIE 3 - DATAFRAMES ET SPARK SQL")
schema = StructType([StructField(c, StringType(), True) for c in
                     ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city", "channel", "status"]]
                    + [StructField("amount_mad", DoubleType(), True), StructField("event_time", StringType(), True)])
df = spark.read.schema(schema).json(HIST).withColumn("event_time", F.to_timestamp("event_time"))
df.createOrReplaceTempView("transactions")
dfc = df.filter(F.col("status") == "COMPLETED")
df_city = dfc.groupBy("city").agg(F.round(F.sum("amount_mad"), 2).alias("total")).orderBy(F.desc("total"))
sql_city = spark.sql("SELECT city, ROUND(SUM(amount_mad),2) AS total FROM transactions "
                     "WHERE status='COMPLETED' GROUP BY city ORDER BY total DESC")
rdd_map = {c: v[0] for c, v in by_city.collect()}
df_map = {r.city: r.total for r in df_city.collect()}
sql_map = {r.city: r.total for r in sql_city.collect()}
print("COMPLETED (DataFrame) :", dfc.count())
print("RDD = DataFrame = SQL :", rdd_map == df_map == sql_map)

merchants = spark.read.option("multiline", "true").json(REF)
print("Commercants :", merchants.count())
joined = (dfc.filter(F.col("type") == "P2M").alias("t")
          .join(merchants.alias("m"), F.col("t.payee_id") == F.col("m.merchant_id"))
          .select("t.*", F.col("m.category"), F.col("m.city").alias("merchant_city"))
          .withColumnRenamed("city", "transaction_city"))
cat = (joined.groupBy("category", "transaction_city")
       .agg(F.count("*").alias("nb"), F.round(F.sum("amount_mad"), 2).alias("total")))
cat.filter((F.col("category") == "Sante") & (F.col("transaction_city") == "Marrakech")).show()
cat.orderBy(F.desc("total")).show(5)
print("Plan physique de la jointure :")
joined.groupBy("category").count().explain(mode="formatted")

classify = F.udf(lambda a: None if a is None else ("micro" if a < 50 else ("standard" if a <= 2000 else "eleve")))
bands = (df.withColumn("amount_band_udf", classify("amount_mad"))
         .withColumn("amount_band_when", F.when(F.col("amount_mad") < 50, "micro")
                     .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve")))
print("Differences UDF / when :", bands.filter(F.col("amount_band_udf") != F.col("amount_band_when")).count())
bands.groupBy("amount_band_when").count().orderBy("amount_band_when").show()

out = "s3a://lake/silver/transactions_history/"
bands.write.mode("overwrite").partitionBy("city").parquet(out)
back = spark.read.parquet(out)
print("Parquet relu :", back.count(), "lignes,", len(back.columns), "colonnes")
back.filter(F.col("city") == "Rabat").groupBy("status").count().explain(mode="formatted")

banner("TEMPS D'EXECUTION (indicatifs, 3 mesures apres echauffement)")


def chrono(label, fn):
    fn()
    runs = []
    for _ in range(3):
        t = time.time(); fn(); runs.append(time.time() - t)
    print(f"{label:<42} min {min(runs):.2f} s   moyenne {sum(runs)/3:.2f} s")


completed.unpersist()
chrono("RDD textFile+json.loads+reduceByKey", lambda: sc.textFile(HIST).map(json.loads)
       .filter(lambda t: t["status"] == "COMPLETED").map(lambda t: (t["city"], t["amount_mad"]))
       .reduceByKey(add).collect())
chrono("DataFrame JSON groupBy", lambda: df_city.collect())
chrono("Spark SQL JSON GROUP BY", lambda: sql_city.collect())
chrono("DataFrame Parquet groupBy", lambda: back.filter(F.col("status") == "COMPLETED")
       .groupBy("city").agg(F.sum("amount_mad")).collect())
chrono("UDF Python (count)", lambda: df.select(classify("amount_mad").alias("b")).groupBy("b").count().collect())
chrono("when/otherwise (count)", lambda: df.select(F.when(F.col("amount_mad") < 50, "micro")
       .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve").alias("b")).groupBy("b").count().collect())
print("Duree totale du script :", round(time.time() - t0, 1), "s")
spark.stop()
