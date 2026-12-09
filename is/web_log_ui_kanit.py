"""Read the group's Parquet output and keep Spark UI open for evidence capture."""

import argparse
from time import sleep

from pyspark.sql import SparkSession, functions as F


parser = argparse.ArgumentParser()
parser.add_argument("--grup", required=True, type=str.upper)
args = parser.parse_args()
if not (args.grup.isascii() and args.grup.isalnum()):
    parser.error("Grup kodu alfanumerik olmali.")

spark = SparkSession.builder.appName("web-log-ui-kanit").getOrCreate()
try:
    spark.sparkContext.setLogLevel("WARN")
    logs = spark.read.parquet(f"s3a://islenmis/log-{args.grup}/")
    (
        logs.where(F.col("durum").between(500, 599))
        .groupBy("yol")
        .agg(F.count("*").alias("hata_5xx"))
        .orderBy(F.desc("hata_5xx"), "yol")
        .show(10, truncate=False)
    )
    print("Spark UI 5 dakika acik: http://localhost:4040/stages/", flush=True)
    sleep(300)
finally:
    spark.stop()
