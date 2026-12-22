"""Verification Partie 5 (Gold) : KPI 10 min par ville en Delta Lake, comme le notebook 03."""
from pyspark.sql import functions as F

from common import session, banner, DELTA_CONF

spark = session("SahlPay-Verif-Gold", DELTA_CONF)
GOLD = "s3a://lake/gold/kpi_city_10min/"
silver = spark.read.parquet("s3a://lake/silver/transactions_clean/")
banner("SILVER")
print("Lignes Silver :", silver.count())
silver.agg(F.min("event_time"), F.max("event_time")).show(truncate=False)

done = F.col("status") == "COMPLETED"
gold = (silver.groupBy(F.window("event_time", "10 minutes"), F.col("city"))
        .agg(F.count("*").alias("total_transactions"),
             F.sum(F.when(done, 1).otherwise(0)).alias("completed_transactions"),
             F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected_transactions"),
             F.sum(F.when(F.col("status") == "AUTHORIZED", 1).otherwise(0)).alias("authorized_transactions"),
             F.sum(F.when(F.col("status") == "REVERSED", 1).otherwise(0)).alias("reversed_transactions"),
             F.round(F.sum(F.when(done, F.col("amount_mad"))), 2).alias("total_amount_completed_mad"),
             F.round(F.avg(F.when(done, F.col("amount_mad"))), 2).alias("average_amount_completed_mad"))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "city",
                "total_transactions", "completed_transactions", "rejected_transactions", "authorized_transactions",
                "reversed_transactions", "total_amount_completed_mad", "average_amount_completed_mad"))

banner("ECRITURE DELTA")
gold.write.format("delta").mode("overwrite").partitionBy("city").save(GOLD)
g = spark.read.format("delta").load(GOLD)
print("Lignes Gold :", g.count(), "| villes :", g.select("city").distinct().count())
g.orderBy(F.desc("window_start"), "city").show(12, truncate=False)

banner("DESCRIBE HISTORY")
hist = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`")
hist.select("version", "timestamp", "operation", "operationParameters", "operationMetrics").show(truncate=False)
last = hist.agg(F.max("version")).first()[0]
if last and last > 0:
    banner("TIME TRAVEL")
    for v in range(last + 1):
        print(f"versionAsOf {v} :", spark.read.format("delta").option("versionAsOf", v).load(GOLD).count(), "lignes")
spark.stop()
