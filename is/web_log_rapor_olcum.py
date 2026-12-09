"""Grup loglarinda join, kodek ve cikti dosya duzeni olcumleri."""

import argparse
from statistics import median
from time import perf_counter
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--grup", required=True, type=str.upper)
args = parser.parse_args()
if not (args.grup.isascii() and args.grup.isalnum()):
    parser.error("--grup alfanumerik olmali.")
onek = f"log-{args.grup}"
parquet = f"s3a://islenmis/{onek}/"
deney = f"s3a://islenmis/olcum/{onek}/{uuid4().hex}/"

spark = SparkSession.builder.appName("web-log-rapor-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def dosyalar(adres):
    yol = spark._jvm.org.apache.hadoop.fs.Path(adres)
    sistem = yol.getFileSystem(spark._jsc.hadoopConfiguration())
    liste = sistem.listFiles(yol, True)
    boyutlar = []
    while liste.hasNext():
        dosya = liste.next()
        if dosya.getPath().getName().endswith(".parquet"):
            boyutlar.append(dosya.getLen())
    if not boyutlar:
        raise RuntimeError(f"Parquet dosyasi bulunamadi: {adres}")
    return len(boyutlar), sum(boyutlar)


def karsilastir(sorgular):
    olcumler = {ad: [] for ad in sorgular}
    referans = None
    for tur in range(4):
        sira = list(sorgular)
        if tur % 2:
            sira.reverse()
        for ad in sira:
            basla = perf_counter()
            sonuc = sorgular[ad]().collect()
            sure = perf_counter() - basla
            if referans is None:
                referans = sonuc
            if sonuc != referans:
                raise RuntimeError(f"{ad} farkli sorgu sonucu uretti.")
            if tur:
                olcumler[ad].append(sure)
    for ad, sureler in olcumler.items():
        print(f"{ad}: {', '.join(f'{s:.3f}' for s in sureler)} s | ortanca {median(sureler):.3f} s")
    return referans


try:
    loglar = spark.read.parquet(parquet)
    boyut = (
        spark.read.option("header", True)
        .csv(f"s3a://ham/boyut/{onek}/ip_bilgisi.csv")
    )
    etiketler = [alan for alan in boyut.columns if alan != "ip"]
    if "ip" not in boyut.columns or not etiketler:
        raise RuntimeError(f"Beklenmeyen boyut tablosu sutunlari: {boyut.columns}")
    ip_ozet = (
        boyut.where(F.col("ip").isNotNull() & (F.length(F.trim("ip")) > 0))
        .groupBy("ip")
        .agg(
            F.count("*").alias("satir"),
            F.countDistinct(F.struct(*etiketler)).alias("profil"),
            *(F.min(alan).alias(alan) for alan in etiketler),
        )
    )
    kalite = ip_ozet.agg(
        F.count(F.when(F.col("satir") > 1, 1)).alias("tekrarli_ip"),
        F.count(F.when(F.col("profil") > 1, 1)).alias("celiskili_ip"),
    ).first()
    print(f"IP boyut tablosu | tekrarli IP: {kalite.tekrarli_ip} | celiskili IP: {kalite.celiskili_ip}")
    boyut = ip_ozet.where(F.col("profil") == 1).select("ip", *etiketler)

    def join_sorgusu(ip_bilgisi, sol_ipucu=None):
        sol = loglar if sol_ipucu is None else loglar.hint(sol_ipucu)
        return (
            sol.join(ip_bilgisi, "ip", "left")
            .groupBy(*etiketler)
            .agg(
                F.count("*").alias("istek"),
                F.count(F.when(F.col("durum").between(500, 599), 1)).alias("hata_5xx"),
            )
            .orderBy(*etiketler)
        )

    joinler = {
        "Sort merge": lambda: join_sorgusu(boyut.hint("merge"), "merge"),
        "Broadcast": lambda: join_sorgusu(F.broadcast(boyut)),
    }
    for ad, sorgu in joinler.items():
        print(f"JOIN PLANI {ad}", flush=True)
        sorgu().explain("formatted")
    print("JOIN OLCUMU", flush=True)
    satirlar = karsilastir(joinler)
    if sum(satir["istek"] for satir in satirlar) != loglar.count():
        raise RuntimeError("Sol join toplam istek sayisini degistirdi.")
    for satir in satirlar:
        print(satir.asDict())

    adet, bayt = dosyalar(parquet)
    print(f"ISLENMIS DOSYALAR: {adet} Parquet dosyasi | {bayt} bayt | ortalama {bayt/adet:.2f} bayt")
    kodekler = ("snappy", "zstd", "gzip")
    for kodek in kodekler:
        yol = deney + kodek
        loglar.write.option("compression", kodek).partitionBy("tarih").parquet(yol)
        adet, bayt = dosyalar(yol)
        print(f"KODEK {kodek}: {adet} dosya | {bayt} bayt")

    def kodek_sorgusu(kodek):
        return (
            spark.read.parquet(deney + kodek)
            .where(F.col("durum").between(500, 599))
            .groupBy("yol").count()
            .orderBy(F.desc("count"), "yol").limit(10)
        )

    print("KODEK SORGU OLCUMU", flush=True)
    karsilastir({kodek: lambda k=kodek: kodek_sorgusu(k) for kodek in kodekler})
finally:
    spark.stop()
