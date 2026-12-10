# -*- coding: utf-8 -*-
"""AKIŞ HATTI — IoT (Adım 11 · Z8)

Kafka 'sensorler' ──▶ JSON çöz ──▶ tekrarları at (watermark içinde) ──▶ iki akış sorusu ──▶ Delta (MERGE)

  A1 (eşik/uyarı) : Hangi sensör son 1 dakikada normalin dışına çıktı?  (titreşim > 1.0 ya da sıcaklık > 45 °C)
  A2 (eğilim/hız) : Bölge başına dakikalık ölçüm sayısı ve ortalama sıcaklık — hangi bölge sustu / ısındı?

Çalıştırma:
  docker compose exec spark spark-submit is/akis_iot.py --etiket kart
  (ayrı terminalde)  docker compose exec araclar python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 180

Kararlar (senaryo kartı: uyarı ≤ 30 s · geç veri %1, en fazla 30 dk · kayıp ≤ %1):
  • Tetik 10 s + 'update' çıktı kipi → bir pencere kapanmayı beklemeden her 10 s'de güncellenir: uyarı ≤ ~20 s
  • Watermark 2 dk → geç olayların ~%93'ü (2–30 dk gecikenler) atılır = olayların ~%0,93'ü < %1 sınırı
  • Teslim: checkpoint (Kafka ofsetleri) + Delta'ya MERGE (pencere+anahtar üzerine yaz) = tam bir kez
  • Üreticinin iki kez gönderdiği olaylar dropDuplicatesWithinWatermark ile ayıklanır
"""
import argparse
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="kart", help="deney adı: tablolar ve checkpoint bu adla ayrılır")
ap.add_argument("--watermark", default="2 minutes")
ap.add_argument("--tetik", default="10 seconds")
ap.add_argument("--konu", default="sensorler", help="Kafka konusu (deneylerde ayrı konu kullanılır)")
ap.add_argument("--baslangic", default="latest", choices=["latest", "earliest"], help="ilk başlatışta nereden okunsun")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra düzgünce dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--coz", type=int, default=0, help="ÇÖKME deneyi: kaç saniye sonra iş aniden ölsün (kill -9 gibi)")
a = ap.parse_args()

SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
KOK = f"s3a://tablolar/akis_{a.etiket}"
CP = f"s3a://islenmis/_checkpoint/akis_{a.etiket}"

spark = SparkSession.builder.appName(f"akis-iot-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "6")      # Kafka konusundaki bölüm sayısıyla aynı

ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", a.baslangic)           # yalnızca İLK başlatışta geçerli; sonrasında checkpoint'ten devam
       .option("failOnDataLoss", "false")
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
              .select("o.*", "kafka_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .filter(F.col("olay_zamani").isNotNull())
              .withWatermark("olay_zamani", a.watermark)
              .dropDuplicatesWithinWatermark(["olay_zamani", "sensor_id", "sicaklik", "nem", "titresim"]))

# A1 — sensör başına 1 dakikalık sabit pencere
a1 = (olaylar.filter(F.col("sensor_id").isNotNull())
             .groupBy(F.window("olay_zamani", "1 minute"), "sensor_id")
             .agg(F.count("*").alias("olcum"), F.max("titresim").alias("en_yuksek_titresim"),
                  F.max("sicaklik").alias("en_yuksek_sicaklik"), F.max("kafka_zamani").alias("son_kafka")))
# A2 — bölge başına 1 dakikalık sabit pencere (toplamı = sayıma giren bütün olaylar → kayıp ölçümü)
a2 = (olaylar.groupBy(F.window("olay_zamani", "1 minute"), "bolge")
             .agg(F.count("*").alias("olcum"), F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik")))


def merge_yaz(tablo, anahtar, uyari=False):
    def f(df, batch_id):
        df = (df.withColumn("pencere_bas", F.col("window.start")).drop("window")
                .withColumn("batch_id", F.lit(batch_id)).withColumn("yazma_zamani", F.current_timestamp()))
        if uyari:
            df = (df.withColumn("anomali", (F.col("en_yuksek_titresim") > 1.0) | (F.col("en_yuksek_sicaklik") > 45))
                    .withColumn("uyari_gecikme_s",
                                F.col("yazma_zamani").cast("double") - F.col("son_kafka").cast("double")))
        if not DeltaTable.isDeltaTable(spark, tablo):
            df.write.format("delta").save(tablo)
        else:
            kosul = " AND ".join(f"t.{k} <=> s.{k}" for k in ["pencere_bas", anahtar])   # null-güvenli eşitlik
            (DeltaTable.forPath(spark, tablo).alias("t").merge(df.alias("s"), kosul)
                .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        if uyari:
            yeni = df.filter("anomali").select("pencere_bas", "sensor_id", "en_yuksek_titresim",
                                               "en_yuksek_sicaklik", F.round("uyari_gecikme_s", 1).alias("gecikme_s")).collect()
            for r in yeni:
                print(f"  🚨 UYARI {r.pencere_bas:%H:%M} {r.sensor_id}  titreşim={r.en_yuksek_titresim}  "
                      f"sıcaklık={r.en_yuksek_sicaklik}  (gecikme {r.gecikme_s} s)")
        else:
            print(f"  · batch {batch_id}: {df.count()} bölge-pencere güncellendi")
    return f


s1 = (a1.writeStream.outputMode("update").foreachBatch(merge_yaz(f"{KOK}_anomali", "sensor_id", uyari=True))
        .option("checkpointLocation", f"{CP}/a1").trigger(processingTime=a.tetik).start())
s2 = (a2.writeStream.outputMode("update").foreachBatch(merge_yaz(f"{KOK}_bolge", "bolge"))
        .option("checkpointLocation", f"{CP}/a2").trigger(processingTime=a.tetik).start())

print(f"\n▶ Akış işi çalışıyor · etiket={a.etiket} · watermark={a.watermark} · tetik={a.tetik}")
print("  Şimdi ikinci pencerede üreticiyi başlatın. Durdurmak için Ctrl+C.\n")
import os, threading
if a.coz:
    def _ol():
        print(f"\n💥 ÇÖKME DENEYİ: iş {a.coz} s sonra aniden öldürülüyor (checkpoint'e son yazılan yerden devam edecek)")
        os._exit(1)
    threading.Timer(a.coz, _ol).start()
try:
    if a.sure:
        spark.streams.awaitAnyTermination(a.sure)
        print(f"\n⏹  {a.sure} s doldu, iş düzgünce durduruluyor")
        for s in spark.streams.active:
            s.stop()
    else:
        spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("durduruluyor…")
    for s in spark.streams.active:
        s.stop()
