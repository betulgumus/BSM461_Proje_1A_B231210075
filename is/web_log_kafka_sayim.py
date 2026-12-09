"""Kafka kayitlarini Spark'in hata orani hesabiyla ayni kosullarda sayar."""

import argparse

from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--grup", required=True, type=str.lower)
args = parser.parse_args()

spark = SparkSession.builder.appName("web-log-kafka-sayim").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "Europe/Istanbul")

try:
    kayitlar = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", f"web-loglari-{args.grup}")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select("partition", F.col("value").cast("string").alias("ham"))
        .withColumn("log", F.from_json("ham", "olay_zamani STRING, durum INT"))
        .withColumn("zaman", F.try_to_timestamp("log.olay_zamani"))
    )
    print("Kafka bolumleri ve kayit sayilari:")
    kayitlar.groupBy("partition").count().orderBy("partition").show()
    print("Butun Kafka konusu: fiziksel kayitlar ve birebir ayni JSON tekrarları:")
    kayitlar.agg(
        F.count("*").alias("kafka_kaydi"),
        (F.count("ham") - F.countDistinct("ham")).alias("birebir_tekrar"),
    ).show()

    gecerli = kayitlar.where(F.col("zaman").isNotNull() & F.col("log.durum").between(100, 599))
    print("Hata orani isinin gecerli saydigi kayitlar (Turkiye saati):")
    sunucu_hatasi = F.col("log.durum").between(500, 599)
    (
        gecerli.groupBy(F.window("zaman", "5 minutes").alias("pencere"))
        .agg(
            F.count("*").alias("toplam_istek"),
            F.count(F.when(sunucu_hatasi, 1)).alias("hata_5xx"),
            F.countDistinct("ham").alias("tekil_istek"),
            F.countDistinct(F.when(sunucu_hatasi, F.col("ham"))).alias("tekil_5xx"),
        )
        .select(
            "pencere.start", "pencere.end", "toplam_istek", "hata_5xx",
            F.round(100.0 * F.col("hata_5xx") / F.col("toplam_istek"), 4).alias("ham_hata_pct"),
            "tekil_istek", "tekil_5xx",
            F.round(100.0 * F.col("tekil_5xx") / F.col("tekil_istek"), 4).alias("tekil_hata_pct"),
        )
        .orderBy(F.desc("start")).show(truncate=False)
    )
finally:
    spark.stop()
