"""Bir duzeltme oncesi ve sonrasi Delta surumlerini karsilastirir."""

import argparse
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--grup", type=str.upper)
args = parser.parse_args()
if args.grup and not (args.grup.isascii() and args.grup.isalnum()):
    parser.error("--grup alfanumerik olmali.")
onek = f"log-{args.grup}" if args.grup else "log"
KAYNAK = f"s3a://tablolar/{onek}"
DENEME = f"s3a://tablolar/olcum/{onek}-surum/{uuid4().hex}"

spark = SparkSession.builder.appName("web-log-delta-surumu").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "Europe/Istanbul")


def sunucu_hatalari(veri):
    return veri.where(F.col("durum").between(500, 599))


try:
    loglar = spark.read.format("delta").load(KAYNAK)
    hedef = (
        sunucu_hatalari(loglar).groupBy("yol").count()
        .orderBy(F.desc("count"), "yol").first()
    )
    if hedef is None:
        raise RuntimeError("Deney icin en az bir 5xx kaydi gerekli.")

    loglar.write.format("delta").mode("errorifexists").partitionBy("tarih").save(DENEME)
    tablo = DeltaTable.forPath(spark, DENEME)
    duzeltilecek = (F.col("yol") == hedef["yol"]) & F.col("durum").between(500, 599)
    tablo.update(condition=duzeltilecek, set={"durum": F.lit(200)})

    print(f"Deneme tablosu: {DENEME}")
    print(f"Senaryo: {hedef['yol']} yolundaki 5xx kodlari deneme tablosunda 200 olarak duzeltildi.")
    tablo.history().select("version", "operation").orderBy("version").show(truncate=False)

    olcumler = []
    for surum in (0, 1):
        kayitlar = spark.read.format("delta").option("versionAsOf", surum).load(DENEME)
        sayilar = kayitlar.agg(
            F.count("*").alias("toplam"),
            F.count(F.when(duzeltilecek, 1)).alias("hedef_5xx"),
        ).first()
        print(f"Surum {surum}: toplam kayit={sayilar.toplam}, hedef sayfada 5xx={sayilar.hedef_5xx}")
        olcumler.append(sayilar)
    eski, yeni = olcumler
    if eski.toplam != yeni.toplam or eski.hedef_5xx != hedef["count"] or yeni.hedef_5xx != 0:
        raise RuntimeError("Delta surumleri beklenen sonucu vermedi.")
    print("Delta zaman yolculugu dogrulandi.")

    @F.udf("int")
    def deneme_hatasi(durum):
        raise ValueError("DELTA_KONTROLLU_YAZMA_HATASI")

    # Guncel tablonun deneme kopyasina, hesaplama hatasiyla duran bir ekleme.
    once = tablo.history(1).select("version").first().version
    hatali_girdi = (
        spark.read.format("delta").load(DENEME)
        .limit(1).withColumn("durum", deneme_hatasi("durum"))
    )
    try:
        hatali_girdi.write.format("delta").mode("append").save(DENEME)
    except Exception as hata:
        if "DELTA_KONTROLLU_YAZMA_HATASI" not in str(hata):
            raise
    else:
        raise RuntimeError("Kontrollu hata yazmayi durdurmadi.")
    sonra = tablo.history(1).select("version").first().version
    sayi = spark.read.format("delta").load(DENEME).count()
    if once != sonra or sayi != yeni.toplam:
        raise RuntimeError("Basarisiz yazma tablo gorunumunu degistirdi.")
    print(f"Basarisiz Delta yazmasi | surum: {once} -> {sonra} | toplam kayit: {sayi}")
finally:
    spark.stop()
