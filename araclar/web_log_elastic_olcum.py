"""Grup indeksinde arama, toplama, esleme ve istemci gecikmesini olcer."""

import argparse
import json
import math
from statistics import median
from time import perf_counter
from urllib.request import Request, urlopen

parser = argparse.ArgumentParser()
parser.add_argument("--grup", required=True, type=str.lower)
parser.add_argument("--tekrar", type=int, default=100)
args = parser.parse_args()
if not (args.grup.isascii() and args.grup.isalnum()) or args.tekrar < 100:
    parser.error("Alfanumerik grup kodu ve en az 100 tekrar gerekli.")

adres = f"http://elasticsearch:9200/web-loglari-yanit-suresi-{args.grup}"


def istek(yol, govde=None):
    veri = json.dumps(govde).encode("utf-8") if govde is not None else None
    with urlopen(Request(adres + yol, data=veri, headers={"Content-Type": "application/json"}),
                 timeout=10) as yanit:
        return json.load(yanit)


print("ALAN ESLEMESI")
print(json.dumps(istek("/_mapping"), ensure_ascii=False, indent=2))
arama = {
    "size": 5,
    "query": {"term": {"yol.keyword": "/sepet"}},
    "sort": [{"baslangic_utc": "desc"}],
}
sonuc = istek("/_search", arama)["hits"]
if not sonuc["hits"]:
    raise RuntimeError("/sepet icin kayit bulunamadi.")
print("ARAMA /sepet")
print(json.dumps([kayit["_source"] for kayit in sonuc["hits"]], ensure_ascii=False, indent=2))
toplama = {
    "size": 0,
    "aggs": {"adresler": {"terms": {"field": "yol.keyword", "size": 5},
                         "aggs": {"istek_adedi": {"sum": {"field": "toplam_istek"}}}}},
}
print("TOPLAMA EN SIK OZETLENEN ADRESLER")
print(json.dumps(istek("/_search", toplama)["aggregations"], ensure_ascii=False, indent=2))

for _ in range(5):
    istek("/_search", arama)
sureler = []
for _ in range(args.tekrar):
    basla = perf_counter()
    istek("/_search", arama)
    sureler.append((perf_counter() - basla) * 1000)
p99 = sorted(sureler)[math.ceil(0.99 * len(sureler)) - 1]
print(f"Yerel sirali HTTP aramasi | n={len(sureler)} | p50={median(sureler):.2f} ms | p99={p99:.2f} ms")
