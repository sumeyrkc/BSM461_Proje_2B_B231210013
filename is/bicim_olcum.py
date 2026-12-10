# -*- coding: utf-8 -*-
"""ADIM 6 — Z2 (dosya biçimi), Z4 (nesne deposu), Z10 (kirli veri sayımı).

Çalıştırma:
  docker compose exec spark spark-submit is/bicim_olcum.py

Yaptıkları (her sonuç kanit/olcumler.csv'ye yazılır):
  1. Ham JSON'un toplam boyutu, dosya sayısı, olay başına ortalama bayt
  2. Kirli veri: sütun başına boş/eksik değer sayısı, birebir tekrar eden satır sayısı
  3. Aynı veriyi snappy / zstd / gzip kodekleriyle Parquet'e yazar: boyut, dosya sayısı, yazma süresi
  4. Aynı sorguyu JSON'da ve her Parquet sürümünde 3'er kez çalıştırır: ortalama süre
"""
import sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import yaz, sure_olc, klasor_boyutu

spark = SparkSession.builder.appName("bicim-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

HAM = "s3a://ham/iot/"
# Şemayı elle veriyoruz: çıkarım (inference) bütün JSON'u bir kez fazladan okurdu (H2)
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE, tarih DATE"

print("\n── 1. Ham JSON ─────────────────────────────────────────")
json_bayt, json_dosya = klasor_boyutu(spark, HAM)
ham = spark.read.schema(SEMA).json(HAM)          # tarih sütunu klasör adından (tarih=…) gelir
satir = ham.count()
yaz("A6-Z2", "ham_json_boyut", round(json_bayt / 1e6, 1), "MB", not_=f"{json_dosya} dosya")
yaz("A6-Z4", "ham_json_dosya_sayisi", json_dosya, "dosya", not_=f"ort. {json_bayt/json_dosya/1e6:.1f} MB/dosya")
yaz("A6-Z1", "ham_satir_sayisi", satir, "satır")
yaz("A6-Z1", "olay_basina_json_bayt", round(json_bayt / satir, 1), "bayt/olay", not_="Z1 ölçek hesabında kullanılır")

print("\n── 2. Kirli veri sayımı ────────────────────────────────")
alanlar = ["sensor_id", "bolge", "sicaklik", "nem", "titresim"]
# JSON'da 'eksik alan' ile 'null değer' Spark'ta ikisi de null olur; ikisini ayırmak için ham metne bakıyoruz
metin = spark.read.text(HAM)
for a in alanlar:
    eksik = metin.filter(~F.col("value").contains(f'"{a}":')).count()
    bos = metin.filter(F.col("value").contains(f'"{a}": null')).count()
    yaz("A6-Z10", f"eksik_alan_{a}", eksik, "kayıt")
    yaz("A6-Z10", f"bos_deger_{a}", bos, "kayıt")
kusurlu = ham.filter(" OR ".join(f"{a} IS NULL" for a in alanlar)).count()
yaz("A6-Z10", "kusurlu_kayit_toplam", kusurlu, "kayıt", not_=f"%{100*kusurlu/satir:.3f}")
tekil = ham.dropDuplicates().count()
yaz("A6-Z10", "tekrar_eden_satir", satir - tekil, "kayıt", not_="birebir aynı satırlar (fazla kopya sayısı)")

print("\n── 3. Parquet · üç kodek ───────────────────────────────")
veri = ham.withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"s3a://islenmis/bicim_deneyi/{kodek}/"
    t0 = time.time()
    veri.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(yol)
    yazma = time.time() - t0
    b, d = klasor_boyutu(spark, yol)
    yaz("A6-Z2", f"parquet_{kodek}_boyut", round(b / 1e6, 1), "MB", not_=f"JSON'un %{100*b/json_bayt:.1f}'i · sıkıştırma oranı {json_bayt/b:.1f}x")
    yaz("A6-Z4", f"parquet_{kodek}_dosya_sayisi", d, "dosya", not_=f"ort. {b/d/1e6:.2f} MB/dosya")
    yaz("A6-Z2", f"parquet_{kodek}_yazma_suresi", round(yazma, 1), "s")

print("\n── 4. Aynı sorgu, iki biçim ────────────────────────────")
# Sorgu: son 3 günde bölge başına ortalama sıcaklık (yalnızca 3 sütun + tarih filtresi gerekir)
def sorgu(df):
    return (df.filter(F.col("tarih") >= F.lit("2026-12-05"))
              .groupBy("bolge").agg(F.avg("sicaklik"), F.count("*")).collect())

ort, s = sure_olc(lambda: sorgu(spark.read.schema(SEMA).json(HAM)))
yaz("A6-Z2", "sorgu_suresi_json", round(ort, 2), "s", 3, " / ".join(f"{x:.2f}" for x in s))
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"s3a://islenmis/bicim_deneyi/{kodek}/"
    ort, s = sure_olc(lambda: sorgu(spark.read.parquet(yol)))
    yaz("A6-Z2", f"sorgu_suresi_parquet_{kodek}", round(ort, 2), "s", 3, " / ".join(f"{x:.2f}" for x in s))

# Tam tarama (filtresiz, bütün sütunlar): pushdown'ın etkisini ayırmak için
ort, s = sure_olc(lambda: spark.read.schema(SEMA).json(HAM).agg(F.avg("nem"), F.max("titresim")).collect())
yaz("A6-Z2", "tam_tarama_json", round(ort, 2), "s", 3)
ort, s = sure_olc(lambda: spark.read.parquet("s3a://islenmis/bicim_deneyi/snappy/").agg(F.avg("nem"), F.max("titresim")).collect())
yaz("A6-Z2", "tam_tarama_parquet_snappy", round(ort, 2), "s", 3)

print("\n✅ Bitti. Bütün sayılar: kanit/olcumler.csv")
spark.stop()
