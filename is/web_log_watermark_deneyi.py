"""Iki dakika geciken bir logu iki watermark ayariyla karsilastirir."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F


def dene(spark, dakika, paketler=None):
    if paketler is None:
        paketler = [("12:04:00", 1), ("12:06:30", 1), ("12:04:30", 1)]
    with TemporaryDirectory(prefix="web-log-watermark-") as klasor:
        kok = Path(klasor)
        girdi = kok / "girdi"
        girdi.mkdir()
        sonuclar = {}

        def pencereyi_kaydet(batch, _batch_id):
            for satir in batch.collect():
                sonuclar[satir["baslangic"]] = satir["istek"]

        olaylar = (
            spark.readStream.schema("zaman STRING").json(str(girdi))
            .select(F.to_timestamp("zaman").alias("olay_zamani"))
        )
        pencereler = (
            olaylar.withWatermark("olay_zamani", f"{dakika} minutes")
            .groupBy(F.window("olay_zamani", "5 minutes"))
            .agg(F.count("*").alias("istek"))
            .select(F.date_format("window.start", "HH:mm").alias("baslangic"), "istek")
        )
        sorgu = (
            pencereler.writeStream.outputMode("update")
            .option("checkpointLocation", str(kok / "checkpoint"))
            .foreachBatch(pencereyi_kaydet).start()
        )
        try:
            for sira, (zaman, adet) in enumerate(paketler):
                gecici = kok / "sonraki.json"
                if adet == 0:
                    continue
                gecici.write_text((json.dumps({"zaman": f"2026-11-28T{zaman}Z"}) + "\n") * adet)
                gecici.rename(girdi / f"{sira}.json")
                sorgu.processAllAvailable()
            atilan = sum(
                operator["numRowsDroppedByWatermark"]
                for ilerleme in sorgu.recentProgress
                for operator in ilerleme["stateOperators"]
            )
            return sonuclar["12:00"], atilan
        finally:
            sorgu.stop()


def main():
    spark = SparkSession.builder.appName("web-log-watermark-deneyi").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        print("12:04:30 olay zamani, 12:06:30 olayindan sonra isleniyor.")
        for dakika, beklenen in ((1, (1, 1)), (3, (2, 0))):
            sayi, atilan = dene(spark, dakika)
            print(f"Watermark {dakika} dk | 12:00-12:05 pencere sayimi: {sayi} | atilan: {atilan}",
                  flush=True)
            if (sayi, atilan) != beklenen:
                raise RuntimeError(f"{dakika} dk deneyinde beklenen sayim ve atilan: {beklenen}")
        print("Watermark deneyi dogrulandi.", flush=True)
        print("Gec veri orani deneyi | watermark 3 dk | her denemede 100 kayit")
        for gec_adet in (1, 50):
            # 12:04:30 datalari 12:06:30 olayi islendikten sonra geliyor.
            paketler = [("12:04:00", 49), ("12:06:30", 51 - gec_adet), ("12:04:30", gec_adet)]
            sayi, atilan = dene(spark, 3, paketler)
            print(f"Gec veri %{gec_adet} | eski pencere sayimi: {sayi} | atilan: {atilan}", flush=True)
            if sayi != 49 + gec_adet or atilan:
                raise RuntimeError("Senaryo gecikmesinde beklenmeyen kayip.")
        print("Gec veri orani deneyi dogrulandi.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
