# -*- coding: utf-8 -*-
"""
A3 - Gercek zamanli sessiz sensor takibi
Gelistiren: Nazli Nur Teke
Grup: B231210013

Kafka -> Sensor durum analizi -> MongoDB

Yeni mesaj gelmese bile sensor durumlari
duzenli araliklarla kontrol edilir.
"""

import argparse
import csv
import json
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer
from pymongo import MongoClient, ReplaceOne

sys.path.insert(0, "/kit")

from araclar.ortak import s3, MONGO_ADRES


# 1. Parametreler

ap = argparse.ArgumentParser()

ap.add_argument("--konu", default="sensorler")
ap.add_argument("--esik", type=int, default=60)
ap.add_argument("--aralik", type=int, default=5)
ap.add_argument("--sure", type=int, default=0)
ap.add_argument("--etiket", default="canli")

args = ap.parse_args()

if args.esik <= 0 or args.aralik <= 0 or args.sure < 0:
    ap.error("Gecersiz sure veya esik degeri.")


# 2. S3 uzerinden sensor listesi

icerik = s3().get_object(
    Bucket="ham",
    Key="boyut/iot/sensorler.csv"
)["Body"].read().decode("utf-8-sig")

sensorler = {
    r["sensor_id"]: r
    for r in csv.DictReader(icerik.splitlines())
}

if not sensorler:
    raise RuntimeError("Sensor listesi bos.")

son_mesajlar = {
    sid: None for sid in sensorler
}

onceki_durumlar = {}

toplam_mesaj = 0
gecersiz_mesaj = 0


# 3. MongoDB baglantisi

mongo = MongoClient(
    MONGO_ADRES,
    serverSelectionTimeoutMS=5000
)

mongo.admin.command("ping")

db = mongo["bsm461"]

koleksiyon = db["sensor_durumlari"]

koleksiyon.create_index("durum")


# 4. Kanit klasoru

klasor = Path("/kit/kanit/nazli-pc")
klasor.mkdir(parents=True, exist_ok=True)

dosya = klasor / f"a3_{args.etiket}_sensor_durumlari.csv"

gecis_dosyasi = (
    klasor / f"a3_{args.etiket}_durum_gecisleri.csv"
)

alanlar = [
    "sensor_id",
    "bolge",
    "model",
    "son_mesaj",
    "kontrol_zamani",
    "sessizlik_saniye",
    "durum"
]


# 5. Kafka tuketicisi

consumer = Consumer({
    "bootstrap.servers": "kafka:29092",
    "group.id": f"a3-nazli-{uuid.uuid4().hex}",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False
})

consumer.subscribe([args.konu])


# 6. Sensor durumlarini hesapla

def durumlari_guncelle():

    simdi = datetime.now(timezone.utc)
    simdi_ts = simdi.timestamp()

    kayitlar = []
    islemler = []
    gecisler = []

    sayac = {
        "AKTIF": 0,
        "SESSIZ": 0,
        "HIC_GORULMEDI": 0
    }

    for sid, bilgi in sorted(sensorler.items()):

        son = son_mesajlar[sid]

        if son is None:

            fark = None
            durum = "HIC_GORULMEDI"

        else:

            fark = round(max(0, simdi_ts - son), 1)

            if fark >= args.esik:
                durum = "SESSIZ"
            else:
                durum = "AKTIF"

        sayac[durum] += 1

        eski = onceki_durumlar.get(sid)

        if eski != durum:

            gecisler.append({
                "zaman": simdi.isoformat(),
                "sensor_id": sid,
                "onceki_durum": eski or "BASLANGIC",
                "yeni_durum": durum
            })

        onceki_durumlar[sid] = durum

        belge = {
            "sensor_id": sid,
            "bolge": bilgi["bolge"],
            "model": bilgi["model"],
            "son_mesaj": (
                datetime.fromtimestamp(
                    son, timezone.utc
                )
                if son is not None else None
            ),
            "kontrol_zamani": simdi,
            "sessizlik_saniye": fark,
            "durum": durum
        }

        kayitlar.append(belge)

        mongo_belge = dict(belge)
        mongo_belge["_id"] = sid
        mongo_belge["deney"] = args.etiket

        islemler.append(
            ReplaceOne(
                {"_id": sid},
                mongo_belge,
                upsert=True
            )
        )

    # MongoDB guncellemesi

    koleksiyon.bulk_write(
        islemler, ordered=False
    )

    # CSV kaniti

    with open(
        dosya,
        "w",
        encoding="utf-8-sig",
        newline=""
    ) as f:

        writer = csv.DictWriter(
            f, fieldnames=alanlar
        )

        writer.writeheader()
        writer.writerows(kayitlar)

    # Durum gecislerinin kaydi

    if gecisler:

        with open(
            gecis_dosyasi,
            "a",
            encoding="utf-8",
            newline=""
        ) as f:

            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "zaman",
                    "sensor_id",
                    "onceki_durum",
                    "yeni_durum"
                ]
            )

            writer.writerows(gecisler)

    # Terminal sonuclari

    print(
        f"\n=== A3 | {simdi:%H:%M:%S} UTC ===",
        flush=True
    )

    print("Toplam sensor:", len(sensorler))
    print("AKTIF:", sayac["AKTIF"])
    print("SESSIZ:", sayac["SESSIZ"])
    print("HIC_GORULMEDI:", sayac["HIC_GORULMEDI"])
    print("Alinan mesaj:", toplam_mesaj)
    print("Gecersiz mesaj:", gecersiz_mesaj)

    sessizler = [
        r["sensor_id"]
        for r in kayitlar
        if r["durum"] == "SESSIZ"
    ]

    if sessizler:

        print(
            "Ilk 10 sessiz sensor:",
            ", ".join(sessizler[:10])
        )

    print(
        "MongoDB belge:",
        koleksiyon.count_documents({
            "deney": args.etiket
        }),
        flush=True
    )


# 7. Surekli takip dongusu

baslangic = time.monotonic()
son_kontrol = baslangic

with open(
    gecis_dosyasi,
    "w",
    encoding="utf-8-sig",
    newline=""
) as f:

    csv.writer(f).writerow([
        "zaman",
        "sensor_id",
        "onceki_durum",
        "yeni_durum"
    ])

print("\nA3 CANLI SENSOR TAKIBI BASLADI")
print("Kafka konusu:", args.konu)
print("Sessizlik esigi:", args.esik, "saniye")
print("Kontrol araligi:", args.aralik, "saniye")
print("Sensor sayisi:", len(sensorler))
print("Durdurmak icin Ctrl+C", flush=True)

try:

    durumlari_guncelle()

    while True:

        msg = consumer.poll(0.5)

        if msg is not None:

            if msg.error():

                print(
                    "Kafka:", msg.error(),
                    flush=True
                )

            else:

                try:

                    olay = json.loads(
                        msg.value().decode("utf-8")
                    )

                    sid = olay.get("sensor_id")

                    if sid in son_mesajlar:

                        _, kafka_ms = msg.timestamp()

                        if kafka_ms >= 0:

                            zaman = kafka_ms / 1000

                        else:

                            zaman = time.time()

                        eski = son_mesajlar[sid]

                        if eski is None or zaman > eski:

                            son_mesajlar[sid] = zaman

                        toplam_mesaj += 1

                    else:

                        gecersiz_mesaj += 1

                except (
                    ValueError,
                    UnicodeError,
                    AttributeError
                ):

                    gecersiz_mesaj += 1

        simdi = time.monotonic()

        # Mesaj gelmese bile kontrol yapilir

        if simdi - son_kontrol >= args.aralik:

            durumlari_guncelle()
            son_kontrol = simdi

        if (
            args.sure > 0
            and simdi - baslangic >= args.sure
        ):

            break

except KeyboardInterrupt:

    print("\nA3 durduruluyor...")

finally:

    try:

        durumlari_guncelle()

        print("\nA3 CANLI TAKIP TAMAMLANDI")
        print("Sonuc dosyasi:", dosya)
        print("Durum gecisleri:", gecis_dosyasi)

    finally:

        consumer.close()
        mongo.close()
