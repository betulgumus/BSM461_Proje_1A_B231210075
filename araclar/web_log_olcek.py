"""Grubun ham JSONL dosyalarindan senaryo olcek hesabini yapar."""

import argparse

from grup import normalle, senaryo
from ortak import s3


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--grup", required=True)
    parser.add_argument("--satir", required=True, type=int, help="Spark'in olctugu ham satir sayisi")
    args = parser.parse_args()
    if args.satir <= 0:
        parser.error("--satir pozitif olmali.")

    grup = normalle(args.grup)
    onek = f"log-{grup}/"
    sayfalar = s3().get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix=onek)
    boyutlar = [
        nesne["Size"]
        for sayfa in sayfalar
        for nesne in sayfa.get("Contents", [])
        if nesne["Key"].endswith(".jsonl")
    ]
    if not boyutlar:
        raise SystemExit(f"s3://ham/{onek} altinda JSONL bulunamadi.")

    kart = senaryo(grup, "log")
    ham_bayt = sum(boyutlar)
    ortalama_bayt = ham_bayt / args.satir
    ortalama_hiz = kart["hiz"]
    tepe_hiz = ortalama_hiz * kart["tepe_carpan"]
    saklama_gun = kart["saklama_gun"]
    print(f"Ham JSONL: {len(boyutlar)} dosya, {ham_bayt} bayt, {args.satir} satir")
    print(f"Ortalama kayit boyutu: {ortalama_bayt:.2f} bayt")
    for kat in (1, 10, 100):
        ortalama = ortalama_hiz * kat
        tepe = tepe_hiz * kat
        gunluk = ortalama * ortalama_bayt * 86400
        print(f"{kat}x: ortalama {ortalama:g} istek/s, tepe {tepe:g} istek/s, "
              f"tepe ham akis {tepe * ortalama_bayt / 1e6:.2f} MB/s, "
              f"gunluk {gunluk / 1e9:.2f} GB, {saklama_gun} gun {gunluk * saklama_gun / 1e12:.2f} TB")


if __name__ == "__main__":
    main()
