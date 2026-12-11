# -*- coding: utf-8 -*-
"""
A3 - Sessiz sensorlerin tespit edilmesi
Gelistiren: Nazli Nur Teke
Grup: B231210013
"""

import argparse
import csv
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES
from pymongo import MongoClient, ReplaceOne

# Parametreler
ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="yeniden")
ap.add_argument("--esik", type=int, default=60)
args = ap.parse_args()

# Spark baglantisi
spark = (
    SparkSession.builder
    .appName("A3-Sessiz-Sensor")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Sensorlerin tamamini oku
sensorler = (
    spark.read
    .option("header", True)
    .csv("s3a://ham/boyut/iot/sensorler.csv")
    .select("sensor_id", "bolge", "model")
    .dropDuplicates(["sensor_id"])
)

# Akis tablosundan son Kafka mesaj zamanini bul
akis = spark.read.format("delta").load(
    f"s3a://tablolar/akis_{args.etiket}_anomali"
)

son_mesajlar = (
    akis.groupBy("sensor_id")
    .agg(F.max("son_kafka").alias("son_mesaj"))
)

# Tum sensorleri son mesaj bilgileriyle birlestir
sonuc = (
    sensorler.join(son_mesajlar, "sensor_id", "left")
    .withColumn("kontrol_zamani", F.current_timestamp())
    .withColumn(
        "sessizlik_saniye",
        F.col("kontrol_zamani").cast("long")
        - F.col("son_mesaj").cast("long")
    )
    .withColumn(
        "durum",
        F.when(
            F.col("son_mesaj").isNull(),
            "HIC_GORULMEDI"
        ).when(
            F.col("sessizlik_saniye") >= args.esik,
            "SESSIZ"
        ).otherwise("AKTIF")
    )
)

kayitlar = sonuc.orderBy("sensor_id").collect()

aktif = sum(r.durum == "AKTIF" for r in kayitlar)
sessiz = sum(r.durum == "SESSIZ" for r in kayitlar)
gorulmedi = sum(
    r.durum == "HIC_GORULMEDI" for r in kayitlar
)

print("\n=== A3 - SESSIZ SENSOR ANALIZI ===")
print("Deney:", args.etiket)
print("Sessizlik esigi:", args.esik, "saniye")
print("Toplam sensor:", len(kayitlar))
print("AKTIF:", aktif)
print("SESSIZ:", sessiz)
print("HIC_GORULMEDI:", gorulmedi)

print("\n=== SESSIZ SENSORLER ===")

for r in kayitlar:
    if r.durum == "SESSIZ":
        print(
            f"{r.sensor_id} | {r.model} | "
            f"{r.bolge} | "
            f"{r.sessizlik_saniye} saniye"
        )

# MongoDB baglantisi
mongo = MongoClient(
    MONGO_ADRES,
    serverSelectionTimeoutMS=5000
)

db = mongo["bsm461"]

# Mevcut koleksiyonlara dokunmadan yeni koleksiyon
koleksiyon = db["sensor_durumlari"]

islemler = []

for r in kayitlar:
    belge = r.asDict()

    belge["_id"] = r.sensor_id
    belge["deney"] = args.etiket

    for alan in ["son_mesaj", "kontrol_zamani"]:
        if belge[alan] is not None:
            belge[alan] = belge[alan].replace(
                tzinfo=timezone.utc
            )

    islemler.append(
        ReplaceOne(
            {"_id": r.sensor_id},
            belge,
            upsert=True
        )
    )

if islemler:
    koleksiyon.bulk_write(islemler)

koleksiyon.create_index("durum")

# Kanit dosyasi
klasor = Path("/kit/kanit/nazli")
klasor.mkdir(parents=True, exist_ok=True)

dosya = klasor / "a3_sensor_durumlari.csv"

alanlar = [
    "sensor_id",
    "bolge",
    "model",
    "son_mesaj",
    "kontrol_zamani",
    "sessizlik_saniye",
    "durum"
]

with open(
    dosya, "w",
    encoding="utf-8-sig",
    newline=""
) as f:

    writer = csv.DictWriter(f, fieldnames=alanlar)
    writer.writeheader()

    for r in kayitlar:
        writer.writerow({
            alan: r[alan] for alan in alanlar
        })

print("\n=== MONGODB DOGRULAMA ===")

for durum in ["AKTIF", "SESSIZ", "HIC_GORULMEDI"]:
    adet = koleksiyon.count_documents(
        {"durum": durum}
    )
    print(f"{durum}: {adet}")

print(
    "MongoDB toplam belge:",
    koleksiyon.count_documents({})
)

print("\nKanit:", dosya)
print("A3 ANALIZI TAMAMLANDI")

mongo.close()
spark.stop()