# -*- coding: utf-8 -*-
"""Ortak ölçüm yardımcıları: her ölçüm kanit/olcumler.csv dosyasına bir satır olarak eklenir."""
import csv, os, time
from datetime import datetime

DOSYA = "/kit/kanit/olcumler.csv"
BASLIK = ["zaman", "adim", "olcum", "deger", "birim", "tekrar", "not"]


def yaz(adim, olcum, deger, birim="", tekrar=1, not_=""):
    yeni = not os.path.exists(DOSYA)
    os.makedirs(os.path.dirname(DOSYA), exist_ok=True)
    with open(DOSYA, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(BASLIK)
        w.writerow([datetime.now().strftime("%Y-%m-%d %H:%M:%S"), adim, olcum, deger, birim, tekrar, not_])
    print(f"  📏 {adim} · {olcum}: {deger} {birim}" + (f"  ({tekrar} tekrar ort.)" if tekrar > 1 else ""))


def sure_olc(fn, kez=3):
    """fn'i `kez` kez çalıştırır, ortalama süreyi (s) döndürür."""
    sureler = []
    for _ in range(kez):
        t0 = time.time()
        fn()
        sureler.append(time.time() - t0)
    return sum(sureler) / len(sureler), sureler


def klasor_boyutu(spark, yol):
    """S3 (s3a://) klasöründeki dosyaların toplam boyutu (bayt) ve dosya sayısı. _delta_log ve _SUCCESS sayılmaz."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    toplam, adet = 0, 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().toString()
        if "_delta_log" in ad or ad.endswith("_SUCCESS") or "/." in ad:
            continue
        toplam += f.getLen()
        adet += 1
    return toplam, adet
