# -*- coding: utf-8 -*-
"""Akış deneyinin sonucunu ölçer (Adım 11.4–11.5 · Z8).

  docker compose exec spark spark-submit is/akis_say.py --etiket kart --gonderilen 35912

--gonderilen: üreticinin en sonda yazdığı "✓ toplam N olay" sayısı (tekrarlar hariç).
Sayıma giren = A2 tablosundaki dakikalık sayımların toplamı. Fark = watermark'ın attığı geç olaylar.
"""
import argparse, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import yaz

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--gonderilen", type=int, default=0)
ap.add_argument("--uretici-log", default=None, help="üretici çıktısının kaydı: '✓ toplam N olay' satırından N okunur")
ap.add_argument("--not", dest="not_", default="")
a = ap.parse_args()
if a.uretici_log:
    import re
    metin = open(f"/kit/{a.uretici_log}", encoding="utf-8", errors="replace").read()
    m = re.findall(r"toplam ([\d.]+) olay", metin)
    a.gonderilen = int(m[-1].replace(".", ""))
    print(f"  üretici kaydından gönderilen olay sayısı: {a.gonderilen}")

spark = SparkSession.builder.appName("akis-say").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
KOK = f"s3a://tablolar/akis_{a.etiket}"

bolge = spark.read.format("delta").load(f"{KOK}_bolge")
sayilan = bolge.agg(F.sum("olcum")).first()[0] or 0
fark = a.gonderilen - sayilan
yaz(f"A11-Z8-{a.etiket}", "gonderilen_olay", a.gonderilen, "olay", not_="üreticinin sayısı (tekrarlar hariç)")
yaz(f"A11-Z8-{a.etiket}", "sayima_giren_olay", sayilan, "olay", not_="A2 tablosu toplamı")
yaz(f"A11-Z8-{a.etiket}", "sayima_girmeyen_olay", fark, "olay",
    not_=f"%{100*fark/a.gonderilen:.2f} · {a.not_}".strip(" ·"))

an = spark.read.format("delta").load(f"{KOK}_anomali")
uyari = an.filter("anomali")
n = uyari.count()
yaz(f"A11-Z8-{a.etiket}", "anomali_uyarisi", n, "sensör-pencere")
if n:
    q = uyari.select(F.percentile_approx("uyari_gecikme_s", [0.5, 0.95]).alias("p"), F.max("uyari_gecikme_s").alias("m")).first()
    yaz(f"A11-Z8-{a.etiket}", "uyari_gecikmesi_p50", round(q["p"][0], 1), "s", not_="Kafka'ya varış → Delta'ya yazılış")
    yaz(f"A11-Z8-{a.etiket}", "uyari_gecikmesi_p95", round(q["p"][1], 1), "s", not_="sınır: 30 s (senaryo kartı)")
    yaz(f"A11-Z8-{a.etiket}", "uyari_gecikmesi_max", round(q["m"], 1), "s")

print("\nDakika başına sayım (ilk 10 pencere):")
bolge.groupBy("pencere_bas").agg(F.sum("olcum").alias("olcum")).orderBy("pencere_bas").show(10, truncate=False)
spark.stop()
