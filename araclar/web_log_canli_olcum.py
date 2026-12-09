"""Kafka'dan Elasticsearch'e yanit suresi ozetinin gorunmesini olcer."""

import argparse
import json
from datetime import datetime, timedelta, timezone
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from confluent_kafka import Producer

from grup import normalle
from ortak import KAFKA

parser = argparse.ArgumentParser()
parser.add_argument("--grup", required=True)
args = parser.parse_args()
grup = normalle(args.grup).lower()
konu = f"web-loglari-{grup}"
adres = f"http://elasticsearch:9200/web-loglari-yanit-suresi-{grup}/_search"
yol = f"/olcum/{uuid4().hex}"
uretici = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "acks": "all"})
hatalar = []


def onay(hata, _mesaj):
    if hata:
        hatalar.append(str(hata))


simdi = datetime.now(timezone.utc)
basla = monotonic()
for i in range(20):
    olay_zamani = simdi if i < 19 else simdi - timedelta(minutes=2)
    kayit = {"olay_zamani": olay_zamani.isoformat(), "durum": 200, "yol": yol, "sure_ms": 100 + i}
    uretici.produce(konu, key=b"10.0.0.1", value=json.dumps(kayit).encode(), on_delivery=onay)
if uretici.flush(15) or hatalar:
    raise RuntimeError(f"Kafka teslim onayi alinamadi: {hatalar}")

govde = json.dumps({
    "size": 0,
    "query": {"term": {"yol.keyword": yol}},
    "aggs": {"istek": {"sum": {"field": "toplam_istek"}}},
}).encode()
ilk_gorunme = None
bulunan = 0
while monotonic() - basla < 120:
    try:
        with urlopen(Request(adres, data=govde, headers={"Content-Type": "application/json"}), timeout=5) as yanit:
            bulunan = int(json.load(yanit)["aggregations"]["istek"]["value"])
    except HTTPError as e:
        if e.code != 404:
            raise
    if bulunan and ilk_gorunme is None:
        ilk_gorunme = monotonic() - basla
    if bulunan >= 20:
        break
    sleep(0.5)

print(f"Deneme yolu: {yol} | Kafka onayli: 20 | ikisi arasinda 2 dk olay zamani farki bulunan son kayit: 1")
print(f"Elasticsearch sayimi: {bulunan} | fark: {20-bulunan}")
if ilk_gorunme is not None:
    print(f"Ilk ozet: {ilk_gorunme:.2f} s | son kontrol: {monotonic()-basla:.2f} s")
if bulunan != 20:
    raise SystemExit("120 saniyede beklenen sayima ulasilamadi.")
