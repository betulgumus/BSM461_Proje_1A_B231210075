# -*- coding: utf-8 -*-
"""TOPLU HAT İSKELETİ — ham JSON (S3) → Parquet → Delta tablosu → sorgu.

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log --toplu 500000
  docker compose exec spark spark-submit is/toplu_is.py --sablon log

Bu dosya ÇALIŞIR hâlde gelir; ama projeniz değildir. "TODO" ile işaretli yerleri kendi şablonunuza
göre değiştirmeniz ve her kararınızı raporda gerekçelendirmeniz beklenir.
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, çarpıklık) · H9 (tablo biçimi)
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F

LOG_SEMA = (
    "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, "
    "durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
)

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--grup", type=str.upper, help="Ayrı üretilen grup verisini oku.")
ap.add_argument("--ui-bekle", type=int, default=0, help="Spark UI icin is bittikten sonra beklenecek saniye.")
a = ap.parse_args()
if a.ui_bekle < 0:
    ap.error("--ui-bekle negatif olamaz.")
if a.grup and (a.sablon != "log" or not (a.grup.isascii() and a.grup.isalnum())):
    ap.error("--grup log sablonu ve alfanumerik grup kodu gerektirir.")

spark = SparkSession.builder.appName(f"toplu-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

onek = f"{a.sablon}-{a.grup}" if a.grup else a.sablon
HAM = f"s3a://ham/{onek}/"
PARQUET = f"s3a://islenmis/{onek}/"
TABLO = f"s3a://tablolar/{onek}"

# ── 1. Ham veriyi oku ──────────────────────────────────────────────────────
t0 = time.time()
okuyucu = spark.read
if a.sablon == "log":
    okuyucu = okuyucu.schema(LOG_SEMA)
    spark.conf.set("spark.sql.session.timeZone", "Europe/Istanbul")
ham = okuyucu.json(HAM)
ham = ham.withColumn("olay_zamani", F.try_to_timestamp("olay_zamani")) \
         .withColumn("tarih", F.to_date("olay_zamani"))
ham_sayi = ham.count()
print(f"ham satır: {ham_sayi:,}   ({time.time()-t0:.1f} s)")

# ── 2. Temizle ─────────────────────────────────────────────────────────────
# TODO (Z10, H4–H7): kirli kayıtlar var (eksik alan, boş değer, tekrar eden olay). Ne yapacaksınız —
#             atmak mı, düzeltmek mi, ayrı bir tabloya almak mı? Kaç kayıt etkilendi? Raporda yazın.
gecerli = ham.dropna(subset=["olay_zamani"])
if a.sablon == "log":
    gecerli = gecerli.where((F.length(F.trim("yol")) > 0) & F.col("durum").between(100, 599))
temiz = gecerli.dropDuplicates()
if a.sablon == "log":
    gecerli_sayi = gecerli.count()
    print(f"Gecersiz kayit: {ham_sayi - gecerli_sayi:,}")
    print(f"Birebir tekrar: {gecerli_sayi - temiz.count():,}")

# ── 3. Parquet olarak yaz ──────────────────────────────────────────────────
# TODO (H2, H9): hangi sütuna göre bölümlüyorsunuz, neden? Kaç dosya oluştu (küçük dosya problemi, H4)?
t0 = time.time()
temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
print(f"Parquet yazıldı: {PARQUET}   ({time.time()-t0:.1f} s)")

# ── 4. Delta tablosu ───────────────────────────────────────────────────────
# TODO (H9): tabloya ikinci bir yazma (ör. düzeltme ya da yeni gün) yapın ve zaman yolculuğuyla
#            eski sürümü okuyun. Atomik commit'in sizi hangi hatadan koruduğunu raporda anlatın.
temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
print("Delta sürümleri:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

# ── 5. Bir analiz sorgusu ve fiziksel planı ────────────────────────────────
tablo = spark.read.format("delta").load(TABLO)
if a.sablon == "log":
    saatlik = (
        tablo.groupBy(F.hour("olay_zamani").alias("saat_tr"))
        .agg(F.count("*").alias("toplam_istek"))
        .orderBy(F.desc("toplam_istek"), "saat_tr")
    )
    hatalar = (
        tablo.where(F.col("durum").between(500, 599))
        .groupBy("yol")
        .agg(F.count("*").alias("hata_5xx"))
        .orderBy(F.desc("hata_5xx"), "yol")
    )
    print("Gunun saatine gore toplam trafik (Turkiye saati):")
    saatlik.show(24, truncate=False)
    print("En cok 5xx hatasi gorulen sayfalar:")
    hatalar.show(10, truncate=False)
    print("5xx sorgusunun fiziksel plani:")
    hatalar.limit(10).explain(mode="formatted")
    if a.ui_bekle:
        print(f"Spark UI {a.ui_bekle} saniye acik: {spark.sparkContext.uiWebUrl}", flush=True)
        time.sleep(a.ui_bekle)
    spark.stop()
    raise SystemExit(0)

ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]

# TODO (H6–H7): bu sorguyu kendi sorunuzla değiştirin. explain() çıktısını raporda satır satır
#               yorumlayın: hangi aşamalar var, shuffle nerede, hangi filtre aşağı itildi (pushdown)?
sorgu = (tablo.filter(F.col("tarih") >= F.date_sub(F.current_date(), 3))
              .groupBy(ANAHTAR).count()
              .orderBy(F.desc("count")))
sorgu.explain(mode="formatted")
t0 = time.time()
sorgu.show(10, truncate=False)
print(f"sorgu süresi: {time.time()-t0:.2f} s")

# ── 6. Çarpıklık kontrolü (H3, H7) ─────────────────────────────────────────
# En büyük anahtar toplamın yüzde kaçı? Bölümlere eşit dağılıyor mu? (en dolu ÷ ortalama)
toplam = tablo.count()
en_buyuk = sorgu.first()["count"]
print(f"en büyük anahtarın payı: %{100*en_buyuk/toplam:.1f}   (ideal dağılımda her anahtar eşit pay alırdı)")
# TODO (H7): bu anahtara göre join ya da groupBy yapan bir işte ne olur? Spark UI'da (localhost:4040)
#            görev sürelerine bakın; gerekiyorsa tuzlama uygulayıp ÖNCE/SONRA süresini ölçün.

spark.stop()
