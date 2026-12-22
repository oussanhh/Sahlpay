"""Session Spark commune aux scripts du pipeline SahlPay (lances par demo.py).

Les identifiants MinIO viennent des variables d'environnement (transmises au conteneur jupyter par docker-compose.yml depuis .env) :
aucun secret n'est ecrit dans le code.
"""
import os
import sys

from pyspark.sql import SparkSession

sys.stdout.reconfigure(line_buffering=True)

DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


def session(app, extra=None):
    b = (
        SparkSession.builder.appName(app)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def banner(title):
    print("\n" + "=" * 78 + "\n" + title + "\n" + "=" * 78, flush=True)
