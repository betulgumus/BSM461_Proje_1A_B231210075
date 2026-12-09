"""Ayni temiz web loglarinda JSON ve Parquet boyutu ile sorgu suresini olcer."""

import argparse
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--grup", type=str.upper)
args = parser.parse_args()
if args.grup and not (args.grup.isascii() and args.grup.isalnum()):
    parser.error("--grup alfanumerik olmali.")
onek = f"log-{args.grup}" if args.grup else "log"
PARQUET = f"s3a://islenmis/{onek}/"
JSON = f"s3a://islenmis/olcum/{onek}-json/"

spark = SparkSession.builder.appName("web-log-bicim-olcumu").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "Europe/Istanbul")


def boyut_bayt(adres):
    yol = spark._jvm.org.apache.hadoop.fs.Path(adres)
    dosya_sistemi = yol.getFileSystem(spark._jsc.hadoopConfiguration())
    return dosya_sistemi.getContentSummary(yol).getLength()


def hatalari_say(veri):
    return (
        veri.where(F.col("durum").between(500, 599))
        .groupBy("yol").count()
        .orderBy(F.desc("count"), "yol")
        .limit(10)
        .collect()
    )


try:
    temiz = spark.read.parquet(PARQUET)
    temiz.write.mode("overwrite").partitionBy("tarih").json(JSON)

    okumalar = {
        "JSON": lambda: spark.read.schema(temiz.schema).json(JSON),
        "Parquet": lambda: spark.read.parquet(PARQUET),
    }
    olcumler = {bicim: [] for bicim in okumalar}
    beklenen = hatalari_say(okumalar["Parquet"]())
    if hatalari_say(okumalar["JSON"]()) != beklenen:
        raise RuntimeError("Isinma sorgularinin sonuclari farkli.")

    for sira in (("JSON", "Parquet"), ("Parquet", "JSON"), ("JSON", "Parquet")):
        for bicim in sira:
            baslangic = perf_counter()
            sonuc = hatalari_say(okumalar[bicim]())
            olcumler[bicim].append(perf_counter() - baslangic)
            if sonuc != beklenen:
                raise RuntimeError(f"{bicim} sorgusunun sonucu beklenenle eslesmedi.")

    print("Ayni kayitlar, ayni 5xx sorgusu; sure okumayi ve hesaplamayi kapsar.")
    for bicim, adres in (("JSON", JSON), ("Parquet", PARQUET)):
        sureler = olcumler[bicim]
        tekrarlar = ", ".join(f"{sure:.3f}" for sure in sureler)
        print(f"{bicim}: {boyut_bayt(adres):,} bayt | sureler (s): {tekrarlar} | ortanca: {median(sureler):.3f} s")
finally:
    spark.stop()
