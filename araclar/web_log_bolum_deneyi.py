"""Ayni S3 loglarini Kafka'da IP ve IP+yol anahtarlariyla karsilastirir."""

import argparse
import json
from collections import Counter
from contextlib import closing
from itertools import islice
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from grup import normalle
from ortak import KAFKA, s3

parser = argparse.ArgumentParser()
parser.add_argument("--grup", required=True)
args = parser.parse_args()
grup = normalle(args.grup)
depo = s3()
onek = f"log-{grup}/"
dosyalar = sorted(
    nesne["Key"]
    for sayfa in depo.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix=onek)
    for nesne in sayfa.get("Contents", [])
    if nesne["Key"].endswith(".jsonl")
)
if not dosyalar:
    raise SystemExit(f"s3://ham/{onek} altinda ham log yok.")

deney = uuid4().hex[:10]
konular = {tip: f"olcum-{grup.lower()}-{tip}-{deney}" for tip in ("ip", "ip-yol")}
admin = AdminClient({"bootstrap.servers": KAFKA})
for sonuc in admin.create_topics([NewTopic(konu, 4, 1) for konu in konular.values()]).values():
    sonuc.result(timeout=30)

dagilimlar = {konu: Counter() for konu in konular.values()}
hatalar = []


def teslim(hata, mesaj):
    if hata:
        hatalar.append(str(hata))
    else:
        dagilimlar[mesaj.topic()][mesaj.partition()] += 1


uretici = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
adet = 0
for dosya in dosyalar:
    with closing(depo.get_object(Bucket="ham", Key=dosya)["Body"]) as akim:
        for satir in islice(akim.iter_lines(), 1000):
            kayit = json.loads(satir)
            ip, yol = kayit.get("ip"), kayit.get("yol")
            if not ip or not yol:
                continue
            for tip, anahtar in (("ip", ip), ("ip-yol", f"{ip}|{yol}")):
                uretici.produce(konular[tip], key=anahtar.encode(), value=satir, on_delivery=teslim)
            uretici.poll(0)
            adet += 1

if uretici.flush(45) or hatalar or not adet:
    raise RuntimeError(f"Gonderim dogrulanamadi: {hatalar[:3]}")
for tip, konu in konular.items():
    sayilar = [dagilimlar[konu][bolum] for bolum in range(4)]
    if sum(sayilar) != adet:
        raise RuntimeError(f"{konu}: bolum toplami girdiyle eslesmiyor.")
    print(f"{tip} | konu={konu} | n={adet} | bolumler={sayilar} | en dolu/ortalama={max(sayilar)/(adet/4):.3f}")
print("IP+yol anahtari ayni IP'nin farkli yollarini bolusturur; IP genelinde sira korunmaz.")
