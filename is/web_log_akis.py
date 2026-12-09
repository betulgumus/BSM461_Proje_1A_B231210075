"""Kafka'daki mevcut web loglarini bes dakikalik olay zamani pencerelerinde sayar."""

import argparse
import hashlib
import json
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F


def elastic_istek(adres, yol, govde):
    istek = Request(
        adres + yol, data=govde.encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"}, method="POST",
    )
    with urlopen(istek, timeout=30) as yanit:
        return json.load(yanit)


def elastic_yaz(batch, _batch_id):
    satirlar = []
    for kayit in batch.toJSON().toLocalIterator():
        belge = json.loads(kayit)
        kimlik = belge["baslangic_utc"]
        if args.analiz == "yanit-suresi":
            anahtar = json.dumps([kimlik, belge["yol"]], ensure_ascii=False)
            kimlik = hashlib.sha256(anahtar.encode("utf-8")).hexdigest()
        satirlar.append(json.dumps({"index": {
            "_index": indeks, "_id": kimlik,
        }}))
        satirlar.append(kayit)
        if len(satirlar) >= 500:
            bulk_yaz(satirlar)
            satirlar.clear()
    if satirlar:
        bulk_yaz(satirlar)


def bulk_yaz(satirlar):
    yanit = elastic_istek(args.elastic_adresi, "/_bulk?refresh=wait_for", "\n".join(satirlar) + "\n")
    if yanit["errors"]:
        hata = next(item["index"]["error"] for item in yanit["items"] if "error" in item["index"])
        raise RuntimeError(f"Elasticsearch yazma hatasi: {hata}")
    print(f"Elasticsearch'e yazilan pencere: {len(satirlar) // 2}", flush=True)


parser = argparse.ArgumentParser()
parser.add_argument("--analiz", choices=["hata-orani", "yanit-suresi"], default="hata-orani")
parser.add_argument("--grup", type=str.lower, help="Gruba ait Kafka konusu ve Elasticsearch indeksi.")
parser.add_argument("--cikti", choices=["konsol", "elasticsearch"], default="konsol")
parser.add_argument("--elastic-adresi", default="http://elasticsearch:9200")
parser.add_argument("--canli", action="store_true", help="Yeni Kafka kayitlarini bekle.")
parser.add_argument("--checkpoint", help="Canli is icin kalici Spark checkpoint yolu.")
parser.add_argument("--watermark-dakika", type=int, default=10)
args = parser.parse_args()
if args.grup and not (args.grup.isascii() and args.grup.isalnum()):
    parser.error("--grup alfanumerik olmali.")
grup_eki = f"-{args.grup}" if args.grup else ""
indeks = f"web-loglari-{args.analiz}{grup_eki}"
if args.canli and not args.checkpoint:
    parser.error("--canli icin --checkpoint gerekli.")
if args.watermark_dakika <= 0:
    parser.error("--watermark-dakika pozitif olmali.")

spark = SparkSession.builder.appName(f"web-log-{args.analiz}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "4")

ham = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", f"web-loglari{grup_eki}")
    .option("startingOffsets", "earliest")
    .load()
)

sema = "olay_zamani STRING, durum INT"
if args.analiz == "yanit-suresi":
    sema += ", yol STRING, sure_ms DOUBLE"
olaylar = (
    ham.select(F.from_json(F.col("value").cast("string"), sema).alias("log"))
    .select("log.*")
    .withColumn("olay_zamani", F.try_to_timestamp("olay_zamani"))
    .where(F.col("olay_zamani").isNotNull() & F.col("durum").between(100, 599))
)

if args.analiz == "yanit-suresi":
    olaylar = olaylar.where(
        (F.length(F.trim("yol")) > 0) & (F.col("sure_ms") >= 0)
        & (F.col("sure_ms") < float("inf"))
    )
if args.canli:
    olaylar = olaylar.withWatermark("olay_zamani", f"{args.watermark_dakika} minutes")

if args.analiz == "yanit-suresi":
    sonuc = (
        olaylar.groupBy(F.window("olay_zamani", "5 minutes"), "yol")
        .agg(
            F.count("*").alias("toplam_istek"),
            F.round(F.avg("sure_ms"), 2).alias("ortalama_sure_ms"),
        )
        .select(
            F.col("window.start").alias("baslangic_utc"),
            F.col("window.end").alias("bitis_utc"),
            "yol", "toplam_istek", "ortalama_sure_ms",
        )
    )
else:
    sonuc = (
        olaylar.groupBy(F.window("olay_zamani", "5 minutes"))
        .agg(
            F.count("*").alias("toplam_istek"),
            F.count(F.when(F.col("durum").between(500, 599), 1)).alias("hata_5xx"),
        )
        .select(
            F.col("window.start").alias("baslangic_utc"),
            F.col("window.end").alias("bitis_utc"),
            "toplam_istek",
            "hata_5xx",
            F.round(100.0 * F.col("hata_5xx") / F.col("toplam_istek"), 2)
            .cast("double").alias("hata_yuzdesi"),
        )
    )

yazici = sonuc.writeStream.outputMode("update")
if args.canli:
    yazici = yazici.option("checkpointLocation", args.checkpoint).trigger(processingTime="10 seconds")
else:
    yazici = yazici.trigger(availableNow=True)
if args.cikti == "elasticsearch":
    yazici = yazici.foreachBatch(elastic_yaz)
else:
    yazici = yazici.format("console").option("truncate", False)
sorgu = yazici.start()
if args.canli:
    son_batch = -1
    while not sorgu.awaitTermination(2):
        for ilerleme in sorgu.recentProgress:
            batch = ilerleme["batchId"]
            if batch <= son_batch or not ilerleme["numInputRows"]:
                continue
            son_batch = batch
            kaynak = ilerleme["sources"][0]
            gec_kayit = sum(
                op.get("numRowsDroppedByWatermark", 0) for op in ilerleme["stateOperators"]
            )
            olcum = {
                "zaman_utc": ilerleme["timestamp"],
                "batch": batch,
                "kayit": ilerleme["numInputRows"],
                "sure_ms": ilerleme["durationMs"].get("triggerExecution"),
                "kafka_gerideki_ofset": kaynak.get("metrics", {}).get("maxOffsetsBehindLatest"),
                "watermark_atilan": gec_kayit,
            }
            print("AKIS_OLCUM " + json.dumps(olcum), flush=True)
else:
    sorgu.awaitTermination()
