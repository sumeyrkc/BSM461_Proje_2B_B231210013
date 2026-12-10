# -*- coding: utf-8 -*-
"""ADIM 9 — Servis deposu (Z6): toplu hattın sonuçlarını MongoDB'ye yükler ve erişim desenlerinin gecikmesini ölçer.

  docker compose --profile servis up -d
  docker compose exec araclar python araclar/servis_mongo.py

Veri modeli (erişim desenine göre):
  sensorler   : { _id: "sensor-026", bolge, model, kurulum_yili, kayip_yuzde, olcum, anomali }
                 → sensör kartı tek okumada gelsin diye her şey GÖMÜLÜ; anahtar = sensor_id (_id)
  bolge_saat  : { _id: "Ege|13", bolge, saat, ort_sicaklik, ort_nem, olcum }   indeks: (bolge, saat)
Erişim desenleri (senaryo kartı: p99 ≤ 200 ms):
  E1 sensör kartı              find_one({_id})                                   _id indeksi
  E2 bölgenin en sorunlu 5'i   find({bolge}).sort(anomali, -1).limit(5)          indeks (bolge, anomali)
  E3 bölgenin 24 saat eğrisi   find({bolge}).sort(saat)                          indeks (bolge, saat)
"""
import random, statistics, sys, time
import pandas as pd
from pymongo import MongoClient, ASCENDING, DESCENDING
sys.path.insert(0, "/kit/is"); sys.path.insert(0, "/kit/araclar")
from olcum import yaz
from ortak import MONGO_ADRES

db = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)["bsm461"]

t2 = pd.read_csv("/kit/analiz/t2_sensor_kayip_anomali.csv")
t1 = pd.read_csv("/kit/analiz/t1_bolge_saat_sicaklik.csv")
db.sensorler.drop(); db.bolge_saat.drop()
db.sensorler.insert_many([{"_id": r.sensor_id, "bolge": r.bolge, "model": r.model, "kurulum_yili": int(r.kurulum_yili),
                           "kayip_yuzde": float(r.kayip_yuzde), "olcum": int(r.olcum), "anomali": int(r.anomali)}
                          for r in t2.itertuples()])
db.bolge_saat.insert_many([{"_id": f"{r.bolge}|{int(r.saat)}", "bolge": r.bolge, "saat": int(r.saat),
                            "ort_sicaklik": float(r.ort_sicaklik), "ort_nem": float(r.ort_nem), "olcum": int(r.olcum)}
                           for r in t1.itertuples() if isinstance(r.bolge, str)])
db.sensorler.create_index([("bolge", ASCENDING), ("anomali", DESCENDING)])
db.bolge_saat.create_index([("bolge", ASCENDING), ("saat", ASCENDING)])
print(f"  yüklendi: sensorler={db.sensorler.count_documents({})} · bolge_saat={db.bolge_saat.count_documents({})}")

sensorler = list(t2.sensor_id)
bolgeler = sorted(b for b in t1.bolge.unique() if isinstance(b, str))
desenler = {
    "E1_sensor_karti": lambda: db.sensorler.find_one({"_id": random.choice(sensorler)}),
    "E2_bolge_en_sorunlu_5": lambda: list(db.sensorler.find({"bolge": random.choice(bolgeler)}).sort("anomali", -1).limit(5)),
    "E3_bolge_24_saat": lambda: list(db.bolge_saat.find({"bolge": random.choice(bolgeler)}).sort("saat", 1)),
}
for ad, fn in desenler.items():
    for _ in range(50):
        fn()                                            # ısınma
    sureler = []
    for _ in range(1000):
        t0 = time.perf_counter(); fn(); sureler.append((time.perf_counter() - t0) * 1000)
    sureler.sort()
    yaz("A9-Z6", f"{ad}_p50", round(statistics.median(sureler), 2), "ms", 1000)
    yaz("A9-Z6", f"{ad}_p99", round(sureler[int(0.99 * len(sureler)) - 1], 2), "ms", 1000, "sınır 200 ms (senaryo kartı)")

plan = db.sensorler.find({"bolge": "Ege"}).sort("anomali", -1).limit(5).explain()
asama = str(plan["queryPlanner"]["winningPlan"])
yaz("A9-Z6", "E2_sorgu_plani", "IXSCAN" if "IXSCAN" in asama else "COLLSCAN", "", not_="indeks kullanılıyor mu")
with open("/kit/kanit/mongo-explain.txt", "w", encoding="utf-8") as f:
    f.write(str(plan["queryPlanner"]["winningPlan"]))
print("\nÖrnek E2 — Ege'nin en sorunlu 5 sensörü:")
for d in db.sensorler.find({"bolge": "Ege"}).sort("anomali", -1).limit(5):
    print(f"   {d['_id']}  model={d['model']}  anomali={d['anomali']}  kayıp=%{d['kayip_yuzde']}")
