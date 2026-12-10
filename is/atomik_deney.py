# -*- coding: utf-8 -*-
"""ADIM 10.4 — Atomik yazma deneyi (Z7, Z4): yarıda kesilen yazma, çıplak Parquet'e ne yapar, Delta'ya ne yapar?

  --asama hazirla        : aynı veriyi (2.989.441 satır) hem çıplak Parquet'e hem Delta'ya yazar (sağlam başlangıç)
  --asama kes --hedef X  : X'in (parquet|delta) üzerine 2 katı veriyle overwrite başlatır ve 4 s sonra işi ÖLDÜRÜR
  --asama kontrol        : iki hedefi okuyup satır sayısını ve Delta geçmişini yazar
"""
import argparse, os, sys, threading, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import yaz, klasor_boyutu

ap = argparse.ArgumentParser()
ap.add_argument("--asama", required=True, choices=["hazirla", "kes", "kontrol"])
ap.add_argument("--hedef", choices=["parquet", "delta"])
ap.add_argument("--gecikme", type=float, default=4.0)
a = ap.parse_args()

spark = SparkSession.builder.appName(f"atomik-{a.asama}-{a.hedef or ''}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
KAYNAK = "s3a://tablolar/sensor_olcum"
PARQ = "s3a://islenmis/atomik_parquet"
DELTA = "s3a://tablolar/atomik_delta"
veri = spark.read.format("delta").load(KAYNAK)

if a.asama == "hazirla":
    n = veri.count()
    veri.write.mode("overwrite").parquet(PARQ)
    veri.write.format("delta").mode("overwrite").save(DELTA)
    yaz("A10-Z7", "atomik_baslangic_satir", n, "satır", not_="hem çıplak Parquet hem Delta")

elif a.asama == "kes":
    buyuk = veri.union(veri).repartition(48)          # yazma birkaç saniye sürsün diye 2 kat veri, 48 dosya
    sc = spark.sparkContext
    def izle():
        # Yazma aşaması (48 görev) başlayıp birkaç görev BİTİNCE işi öldür: tam "yazmanın ortası"
        while True:
            for sid in sc.statusTracker().getActiveStageIds():
                st = sc.statusTracker().getStageInfo(sid)
                if st and st.numTasks == 48 and 3 <= st.numCompletedTasks < 48:
                    print(f"\n💥 Yazma aşamasında 48 görevin {st.numCompletedTasks}'i bitti — iş YARIDA öldürülüyor (elektrik kesintisi gibi)")
                    os._exit(1)
            time.sleep(0.05)
    print(f"→ {a.hedef} hedefine overwrite başlıyor; yazma görevleri yarılanınca iş öldürülecek…")
    threading.Thread(target=izle, daemon=True).start()
    if a.hedef == "parquet":
        buyuk.write.mode("overwrite").parquet(PARQ)
    else:
        buyuk.write.format("delta").mode("overwrite").save(DELTA)
    print("⚠️  Yazma öldürülmeden BİTTİ")

else:
    try:
        np_ = spark.read.parquet(PARQ).count()
        durum = f"{np_} satır okundu"
    except Exception as e:
        np_ = -1
        durum = "OKUNAMADI: " + str(e).split("\n")[0][:120]
    b, d = klasor_boyutu(spark, PARQ)
    yaz("A10-Z7", "kesinti_sonrasi_parquet", np_, "satır", not_=f"{durum} · klasörde {d} dosya kaldı")
    nd = spark.read.format("delta").load(DELTA).count()
    b2, d2 = klasor_boyutu(spark, DELTA)
    yaz("A10-Z7", "kesinti_sonrasi_delta", nd, "satır", not_=f"klasörde {d2} veri dosyası (commit edilmemiş artıklar dahil)")
    print("\nDelta geçmişi (yarıda kalan yazma burada YOK — commit olmadı):")
    spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`").select("version", "timestamp", "operation").show(truncate=False)
spark.stop()
