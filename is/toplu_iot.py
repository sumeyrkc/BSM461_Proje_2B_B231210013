# -*- coding: utf-8 -*-
"""TOPLU HAT — IoT sensör telemetrisi (Adım 7, 8, 10 · Z3, Z5, Z7, Z10)

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_iot.py

Akış:
  ham JSON (s3a://ham/iot) ──▶ temizle (tekrar at · sensor_id/ölçümü boş olanı karantinaya al)
       ──▶ Delta v0 (s3a://tablolar/sensor_olcum, günde 1 dosya)
       ──▶ Delta v1: boş 'bolge' alanlarını boyut tablosundan DÜZELT (MERGE)  ← ikinci yazma
       ──▶ boyut tablosuyla join (sensorler.csv: model, kurulum_yili)
       ──▶ T1: bölge × saat sıcaklık deseni   T2: sensör başına veri kaybı ve anomali sıklığı
Toplu sorular:
  T1 — Bölgelerde günün saatine göre ortalama sıcaklık nasıl değişiyor? (günlük desen)
  T2 — Hangi sensörler ne kadar veri kaybediyor ve anomaliler hangi sensör/model/saatte yoğunlaşıyor?
Bütün ölçümler kanit/olcumler.csv · plan kanit/explain-1.txt · grafik verisi analiz/*.csv
"""
import csv, os, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F, Window
from olcum import yaz, sure_olc, klasor_boyutu

spark = SparkSession.builder.appName("toplu-iot").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

HAM = "s3a://ham/iot/"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
KARANTINA = "s3a://islenmis/iot_karantina/"
TABLO = "s3a://tablolar/sensor_olcum"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE, tarih DATE"
ANOMALI_TITRESIM = 1.0          # normal titreşim ~0.2 ± 0.05; 1.0 üstü = anomali (verideki dağılıma bakılarak)
os.makedirs("/kit/analiz", exist_ok=True)


def csv_yaz(df, ad):
    satirlar = df.collect()
    with open(f"/kit/analiz/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in satirlar:
            w.writerow(list(r))
    print(f"  📄 analiz/{ad}.csv ({len(satirlar)} satır)")


def plan_yaz(df, dosya):
    metin = spark._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(df._jdf.queryExecution(), "formatted")
    with open(f"/kit/kanit/{dosya}", "w", encoding="utf-8") as f:
        f.write(metin)
    print(f"  📄 kanit/{dosya}")


# ── 1. Oku ─────────────────────────────────────────────────────────────────
print("\n── 1. Oku ──────────────────────────────────────────────")
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
n_ham = ham.count()
print(f"  ham satır: {n_ham:,}")

# ── 2. Temizle (Z10 kirli veri kararı) ─────────────────────────────────────
print("\n── 2. Temizle ──────────────────────────────────────────")
tekilsiz = ham.dropDuplicates()                                     # birebir aynı satırlar: tekrar gönderim
n_tekil = tekilsiz.count()
yaz("A8-Z10", "atilan_tekrar", n_ham - n_tekil, "kayıt", not_="dropDuplicates — aynı olay iki kez yazılmış")

olcumler = ["sicaklik", "nem", "titresim"]
bozuk_kosul = F.col("sensor_id").isNull()
for c in olcumler:
    bozuk_kosul = bozuk_kosul | F.col(c).isNull()
karantina = tekilsiz.filter(bozuk_kosul)
temiz = tekilsiz.filter(~bozuk_kosul)
karantina.write.mode("overwrite").parquet(KARANTINA)
n_kar = spark.read.parquet(KARANTINA).count()
yaz("A8-Z10", "karantinaya_alinan", n_kar, "kayıt",
    not_="sensor_id ya da bir ölçüm boş/eksik: tahmin edilemez → ayrı tabloya (s3a://islenmis/iot_karantina)")
n_bolge_bos = temiz.filter(F.col("bolge").isNull()).count()
yaz("A8-Z10", "bolge_bos_duzeltilecek", n_bolge_bos, "kayıt", not_="bölge sensor_id'den bilinir → boyut tablosundan düzeltilir")

# ── 3. Delta v0 · günde tek dosya (küçük dosya problemi, Z4) ────────────────
print("\n── 3. Delta tablosu ────────────────────────────────────")
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")      # Adım 6 ölçümü: en küçük + en hızlı okunan
t0 = time.time()
(temiz.repartition("tarih")                                          # aynı tarihin satırları tek görevde → günde 1 dosya
      .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
      .partitionBy("tarih").save(TABLO))
yaz("A10-Z7", "delta_v0_yazma_suresi", round(time.time() - t0, 1), "s")
b, d = klasor_boyutu(spark, TABLO)
yaz("A10-Z4", "delta_dosya_sayisi", d, "dosya", not_=f"toplam {b/1e6:.1f} MB · ort. {b/d/1e6:.2f} MB/dosya (birleştirme sonrası)")

# ── 4. Delta v1 · ikinci yazma: boş bölgeleri düzelt (MERGE) ────────────────
from delta.tables import DeltaTable
boyut = (spark.read.option("header", True).csv(BOYUT)
         .withColumn("kurulum_yili", F.col("kurulum_yili").cast("int")))
dt = DeltaTable.forPath(spark, TABLO)
t0 = time.time()
(dt.alias("t").merge(boyut.alias("b"), "t.sensor_id = b.sensor_id AND t.bolge IS NULL")
   .whenMatchedUpdate(set={"bolge": "b.bolge"}).execute())
yaz("A10-Z7", "delta_v1_merge_suresi", round(time.time() - t0, 1), "s", not_="boş bolge → boyut tablosundan")

print("  Delta sürümleri:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation", F.col("operationMetrics")["numTargetRowsUpdated"].alias("guncellenen")).show(truncate=False)
v0_bos = spark.read.format("delta").option("versionAsOf", 0).load(TABLO).filter("bolge IS NULL").count()
v1_bos = spark.read.format("delta").load(TABLO).filter("bolge IS NULL").count()
yaz("A10-Z7", "zaman_yolculugu_v0_bos_bolge", v0_bos, "kayıt", not_="versionAsOf=0 (düzeltme öncesi)")
yaz("A10-Z7", "guncel_v1_bos_bolge", v1_bos, "kayıt", not_="son sürüm (düzeltme sonrası)")

tablo = spark.read.format("delta").load(TABLO).withColumn("saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
tablo.cache()
n_tablo = tablo.count()
yaz("A8-Z5", "temiz_tablo_satir", n_tablo, "satır")

# ── 5. Bölüm anahtarı · sıcak nokta ölçümü (Adım 7 · Z3) ───────────────────
print("\n── 5. Bölüm anahtarı adayları (8 bölüm) ─────────────────")
tablo_m = tablo.join(F.broadcast(boyut.select("sensor_id", "model")), "sensor_id", "left")
for aday in ["sensor_id", "bolge", "model", "tarih", "saat"]:
    sayim = tablo_m.groupBy(aday).count()
    en_buyuk = sayim.agg(F.max("count")).first()[0]
    anahtar_sayisi = sayim.count()
    # Spark/Kafka gibi: bölüm = hash(anahtar) mod 8
    bolum = tablo_m.groupBy(F.pmod(F.hash(aday), F.lit(8)).alias("b")).count()
    st = bolum.agg(F.max("count"), F.avg("count"), F.count("*")).first()
    yaz("A7-Z3", f"anahtar_{aday}_en_buyuk_pay", round(100 * en_buyuk / n_tablo, 2), "%",
        not_=f"{anahtar_sayisi} farklı değer")
    yaz("A7-Z3", f"anahtar_{aday}_en_dolu_bolum_bolu_ort", round(st[0] / (n_tablo / 8), 2), "oran",
        not_=f"8 bölümün {st[2]}'i dolu (1.00 = mükemmel denge)")

# ── 6. Toplu soru T1 · bölge × saat sıcaklık deseni ────────────────────────
print("\n── 6. T1: bölge × saat sıcaklık deseni ──────────────────")
t1 = (tablo.groupBy("bolge", "saat")
           .agg(F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                F.round(F.avg("nem"), 1).alias("ort_nem"), F.count("*").alias("olcum"))
           .orderBy("bolge", "saat"))
csv_yaz(t1, "t1_bolge_saat_sicaklik")

# ── 7. Toplu soru T2 · veri kaybı + anomali (join + toplulaştırma) ─────────
print("\n── 7. T2: sensör başına veri kaybı ve anomali ───────────")
def t2_sorgu(df):
    gunluk = df.groupBy("sensor_id", "tarih").agg(
        F.count("*").alias("olcum"),
        F.sum((F.col("titresim") > ANOMALI_TITRESIM).cast("int")).alias("anomali"))
    beklenen = gunluk.groupBy("tarih").agg(F.percentile_approx("olcum", 0.5).alias("medyan"))
    return (gunluk.join(beklenen, "tarih")
                  .join(boyut, "sensor_id")                        # boyut tablosu join (H7)
                  .groupBy("sensor_id", "bolge", "model", "kurulum_yili")
                  .agg(F.round(100 * (1 - F.sum("olcum") / F.sum("medyan")), 2).alias("kayip_yuzde"),
                       F.sum("olcum").alias("olcum"), F.sum("anomali").alias("anomali"))
                  .orderBy(F.desc("kayip_yuzde")))
t2 = t2_sorgu(tablo)
plan_yaz(t2, "explain-1.txt")
t2.show(12, truncate=False)
csv_yaz(t2, "t2_sensor_kayip_anomali")

anomali_saat = (tablo.join(F.broadcast(boyut.select("sensor_id", "model")), "sensor_id")
                     .filter(F.col("titresim") > ANOMALI_TITRESIM)
                     .groupBy("model", "saat").count().orderBy("model", "saat"))
csv_yaz(anomali_saat, "t2_anomali_model_saat")
yaz("A8-Z10", "anomali_toplam", tablo.filter(F.col("titresim") > ANOMALI_TITRESIM).count(), "olay",
    not_=f"titresim > {ANOMALI_TITRESIM}")

# ── 8. Performans kararı · broadcast ↔ sort-merge join (Adım 8.4 · Z5) ─────
print("\n── 8. Performans: join stratejisi (3'er tekrar) ─────────")
olay_tablo = tablo.select("sensor_id", "tarih", "sicaklik", "titresim")
def join_sorgu(ipucu):
    return (olay_tablo.join(boyut.hint(ipucu), "sensor_id")
                      .groupBy("model").agg(F.avg("sicaklik"), F.max("titresim")).collect())
join_sorgu("broadcast")                                              # ısınma (önbellek, JIT)
ort_b, s_b = sure_olc(lambda: join_sorgu("broadcast"))
ort_m, s_m = sure_olc(lambda: join_sorgu("merge"))
yaz("A8-Z5", "join_broadcast_sure", round(ort_b, 2), "s", 3, " / ".join(f"{x:.2f}" for x in s_b))
yaz("A8-Z5", "join_sortmerge_sure", round(ort_m, 2), "s", 3, " / ".join(f"{x:.2f}" for x in s_m))
plan_yaz(olay_tablo.join(boyut.hint("merge"), "sensor_id").groupBy("model").agg(F.avg("sicaklik")), "explain-2-sortmerge.txt")
plan_yaz(olay_tablo.join(boyut.hint("broadcast"), "sensor_id").groupBy("model").agg(F.avg("sicaklik")), "explain-3-broadcast.txt")

print("\n── 8b. Performans: shuffle bölüm sayısı (3'er tekrar) ───")
for n in [8, 200]:
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    ort, s = sure_olc(lambda: t2_sorgu(tablo).collect())
    yaz("A8-Z5", f"t2_sure_shuffle_{n}", round(ort, 2), "s", 3, " / ".join(f"{x:.2f}" for x in s))
spark.conf.set("spark.sql.shuffle.partitions", "8")

print("\n✅ Toplu hat bitti.")
print("📸 Spark UI hâlâ açık: tarayıcıda http://localhost:4040 → 'Stages' sekmesinin ve bir aşamanın")
print("   'Summary Metrics' (görev süresi dağılımı) bölümünün ekran görüntüsünü alıp kanit/ klasörüne")
print("   spark-ui-1.png, spark-ui-2.png adıyla kaydedin. Sonra buraya dönüp Enter'a basın.")
try:
    input()
except EOFError:
    pass
spark.stop()
