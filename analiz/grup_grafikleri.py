"""Raporda kullanılan 14–27 Kasım toplu Spark sonuçlarından iki grafik üretir."""

from pathlib import Path
import argparse

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--cikti", type=Path, default=Path(__file__).resolve().parents[1] / "kanit")
output = parser.parse_args().cikti
output.mkdir(parents=True, exist_ok=True)

saatlik = [6176, 3701, 1892, 1211, 542, 613, 590, 1194, 1821, 3065, 4310, 4909,
           4885, 4925, 5447, 4874, 4886, 4916, 4880, 5476, 6126, 7439, 7874, 7998]
hatalar = [
    ("/yardim", 361), ("/odeme", 349), ("/", 345), ("/static/logo.png", 345),
    ("/urunler", 343), ("/static/app.js", 334), ("/sepet", 322),
    ("/hesabim", 319), ("/api/arama", 316), ("/kampanya", 314),
]
assert sum(saatlik) == 99750

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.titleweight": "bold"})


def kaydet(fig, ad):
    fig.text(0.13, 0.025, "B231210075 · 14 günlük Spark toplu analizi · 99.750 temiz kayıt",
             color="#475569", fontsize=9)
    fig.savefig(output / ad, dpi=180, bbox_inches="tight", pad_inches=0.22)
    plt.close(fig)


fig, ax = plt.subplots(figsize=(9, 4.1))
ax.bar(range(24), saatlik, color=["#123f63" if s == 23 else "#79b3d1" for s in range(24)])
ax.set(title="Saatlere göre toplam trafik", xlabel="Saat (Türkiye saati)", ylabel="İstek sayısı")
ax.set_xticks(range(0, 24, 2), [f"{s:02d}" for s in range(0, 24, 2)])
ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:,.0f}".replace(",", ".")))
ax.grid(axis="y", alpha=0.18)
ax.set_axisbelow(True)
ax.set_ylim(0, 9000)
ax.annotate("7.998 istek", (23, 7998), xytext=(-4, 8), textcoords="offset points", ha="right")
fig.subplots_adjust(bottom=0.19)
kaydet(fig, "grup-saatlik-trafik.png")

fig, ax = plt.subplots(figsize=(9, 4.7))
yollar, adetler = zip(*hatalar)
barlar = ax.barh(yollar, adetler, color=["#a83c38"] + ["#d78072"] * 9)
ax.invert_yaxis()
ax.set(title="En çok 5xx hatası görülen 10 adres", xlabel="5xx hata adedi")
ax.set_xlim(0, 400)
ax.bar_label(barlar, padding=4)
ax.grid(axis="x", alpha=0.18)
ax.set_axisbelow(True)
fig.subplots_adjust(left=0.24, bottom=0.18)
kaydet(fig, "grup-5xx-adresler.png")
