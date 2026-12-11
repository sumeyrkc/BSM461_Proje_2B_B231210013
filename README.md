# BSM461 Dönem Projesi — Grup B231210013 · Şablon 3: IoT sensör telemetrisi

200 sensörün sıcaklık, nem ve titreşim ölçümlerini **Kafka → Spark Structured Streaming → Delta Lake** ile canlı izleyen,
**S3 → Spark → Delta** ile 14 günlük geçmişi analiz eden ve sonuçları **MongoDB → pano** ile sunan uçtan uca hat.

Başlangıç kiti: <https://github.com/sumeyyekaynak/bsm461-proje-kit> (kitin kendi README'si: [`docs/KIT_README.md`](docs/KIT_README.md)).
Senaryo kartı: [`kanit/senaryo.txt`](kanit/senaryo.txt) · bütün ölçümler: [`kanit/olcumler.csv`](kanit/olcumler.csv).

## Kitten farklar

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | `s3` sağlık denetimi `localhost:9333` → `127.0.0.1:9333` | Kapsayıcıda `localhost` IPv6'ya (`::1`) çözülüyor, SeaweedFS yalnızca IPv4'te dinliyor; S3 çalışırken "unhealthy" sayılıp Spark ve araçlar başlamıyordu (raporun 11.4. bölümü) |
| `is/`, `araclar/`, `analiz/`, `deney/` | yeni dosyalar | aşağıda |

## Sıfırdan çalıştırma

Gereken: Docker Desktop (Windows'ta WSL 2), Docker'a en az 5 GB bellek, ~10 GB boş disk. Bütün komutlar bu klasörde çalışır.
Windows'ta Komut İstemi (cmd) ya da PowerShell; macOS/Linux'ta `.bat` dosyalarındaki komutlar aynen kullanılır.

```bash
# 1) Çekirdeği başlat ve doğrula (ilk sefer imajlar iner: 5–15 dk)
docker compose up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py

# 2) Senaryo kartı
docker compose exec -T araclar python araclar/senaryo.py --grup B231210013 --sablon iot > kanit/senaryo.txt

# 3) Toplu veri: 14 gün, 3 milyon olay (aynı grup kodu her seferinde aynı veriyi üretir; ~1 dk)
docker compose exec araclar python araclar/uretici.py --grup B231210013 --sablon iot --toplu 3000000 --gun 14

# 4) Toplu hat (Adım 6–8, 10)
docker compose exec spark spark-submit is/bicim_olcum.py     # JSON↔Parquet, kodekler, kirli veri sayımı
docker compose exec spark spark-submit is/toplu_iot.py       # temizle → Delta → join → T1, T2, explain, performans
#   (sonunda Spark UI için bekler: http://localhost:4040 — Enter ile kapanır)

# 5) Akış hattı (Adım 11): konuyu 6 bölümle aç
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sensorler --partitions 6
#   1. terminal:
docker compose exec spark spark-submit is/akis_iot.py --etiket kart
#   2. terminal ("Akış işi çalışıyor" yazınca):
docker compose exec araclar python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 180
#   bitince 1. terminalde Ctrl+C, sonra üreticinin yazdığı "toplam N olay" ile:
docker compose exec spark spark-submit is/akis_say.py --etiket kart --gonderilen N
```

Kalan deneyler tek komutla (Windows):

```bat
deney\1_akis_ve_atomik.bat      :: watermark %30 geç veri · çökme/yeniden başlatma · atomik yazma   (~15 dk)
deney\2_servis_ve_pano.bat      :: MongoDB servis deposu + gecikme ölçümü + analiz\pano.html        (~3 dk)
deney\3_kirilma.bat             :: Kafka'yı 45 s kapatma · 2000 olay/s tepe yük                       (~10 dk)
deney\4_kalan_deneyler.bat      :: atomik yazma + 2 + 3 art arda
```

Grafikler (pandas + matplotlib gereken bir Python'da, proje kökünden): `python analiz/grafikler.py`

## İkinci bilgisayarda test sırasında bulunan notlar

Nazlı Nur Teke bu README'yi kendi bilgisayarında sıfırdan uyguladı (`kanit/nazli-pc/`). Bulduğu noktalar:

- **Aynı grup kodu, aynı gün → aynı veri.** Üretici "son 14 günü" çalıştırıldığı günden geriye sayar; farklı günlerde
  üretilen veri birkaç yüz satır farklı olur (ör. tekrar sayısı 5.915 yerine 5.895). Bulgular değişmez.
- **Windows PowerShell 5.1'de Türkçe karakterler** `>` yönlendirmesiyle bozulabilir. Senaryo kartını kapsayıcının içinde yazın:
  `docker compose exec araclar sh -c "python araclar/senaryo.py --grup B231210013 --sablon iot > kanit/senaryo.txt"`
- **Bilgisayarda başka bir BSM461 kiti varsa** kapsayıcı adları ve veri birimleri çakışır. Önce eski klasörde
  `docker compose down` çalıştırın, ya da bu klasörde `set COMPOSE_PROJECT_NAME=bsm461nazli` gibi ayrı bir proje adı verin.

Durdurmak: `docker compose stop` · her şeyi silmek: `docker compose --profile servis down -v` (geri alınamaz).

## Dosyalar

```
is/
  olcum.py            ölçümleri kanit/olcumler.csv'ye yazan yardımcı
  bicim_olcum.py      Adım 6 — Z2, Z4, Z10: JSON/Parquet boyut ve süre, snappy/zstd/gzip, kirli veri sayımı
  toplu_iot.py        Adım 7, 8, 10 — Z3, Z5, Z7, Z10: anahtar adayları, toplu hat, explain, broadcast↔sort-merge, Delta MERGE
  akis_iot.py         Adım 11 — Z8: Kafka → 1 dk pencere + 2 dk watermark → Delta MERGE (tam bir kez)
  akis_say.py         akış deneylerinin ölçümü: gönderilen ↔ sayılan, uyarı gecikmesi
  sessiz_sensor.py    A3 — son 60 s'de mesaj göndermeyen sensörler (Nazlı Nur Teke)
  atomik_deney.py     Adım 10.4 — Z7: yarıda kesilen yazma, çıplak Parquet ↔ Delta
araclar/
  servis_mongo.py     Adım 9 — Z6: MongoDB veri modeli + erişim desenlerinin p50/p99 ölçümü
  pano.py             Adım 12 — Z9: MongoDB'den analiz/pano.html (60 s'de bir yenilenir)
analiz/
  grafikler.py, grafik-*.png, t1_*.csv, t2_*.csv    Z10 grafikleri ve toplu sonuçlar
deney/*.bat           deneyleri tek komutla çalıştıran betikler
kanit/                ekran görüntüleri, explain çıktıları, günlükler, olcumler.csv
kanit/nazli-pc/       aynı deneylerin ikinci bilgisayarda tekrarı ve README testi (Nazlı Nur Teke)
```


## Yapay zekâ kullanımı

Kodun bir kısmı Claude (Anthropic) ile beraber yazıldı; `is/sessiz_sensor.py` hazırlanırken ChatGPT'den yararlanıldı. Ayrıntı raporun 12. bölümünde.

## A3 - Canli Sessiz Sensor Takibi

Gelistiren: Nazli Nur Teke

A3, Kafka mesajlarini dogrudan takip ederek 200 sensorun
durumunu her 5 saniyede bir kontrol eder.

Sensor durumlari:
- AKTIF: Son mesaj 60 saniyeden daha yeni.
- SESSIZ: Son mesajin uzerinden en az 60 saniye gecmis.
- HIC_GORULMEDI: Takip oturumunda mesaj alinmamis.

Sonuclar MongoDB sensor_durumlari koleksiyonuna yazilir.

### Calistirma

On kosul: Toplu veri uretimi tamamlanmis olmalidir.

Docker servislerini baslatin:

    docker compose --profile servis up -d

Kafka konusu olusturun:

    docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sensorler-nazli-a3 --partitions 6 --replication-factor 1

A3 takibini baslatin:

    docker compose exec araclar python -u is/sessiz_sensor.py --konu sensorler-nazli-a3 --esik 60 --aralik 5 --etiket canli

Ikinci terminalde veri ureticisini baslatin:

    docker compose exec araclar python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 120 --konu sensorler-nazli-a3

Uretici durduktan sonra sensorlerin sessiz duruma
gecmesini gozlemleyin. A3 programini Ctrl+C ile durdurun.

Ek Python kutuphanesi kurulumu gerekmemektedir.

### Dogrulanan deney sonuclari

- Toplam sensor: 200
- Aktif duruma gecen: 200
- Sessiz duruma gecen: 200
- Toplam durum gecisi: 600
- MongoDB belge sayisi: 200
- Gecerli Kafka mesaji: 23341
- Gecersiz mesaj: 9

### Teknik sinirlamalar

A3, A1 ve A2 Spark akis sorgularindan bagimsizdir.
Kalici checkpoint mekanizmasi bulunmamaktadir.
Yeniden baslatmada onceki takip durumu yuklenmez.
A3 sonuclari mevcut dashboard ile butunlestirilmemistir.
Ayni deney etiketi CSV kanitlarinin uzerine yazar.

## Ikinci Bilgisayar Dogrulamasi

Nazli Nur Teke tarafindan proje ikinci bilgisayarda
kurulmus ve deneyler tekrarlanmistir.

Kanit klasoru: kanit/nazli-pc/

- 17_deney_sonuclari.md: Ayrintili deney sonuclari
- 17b_iki_bilgisayar_karsilastirma.md: Performans karsilastirmasi
- olcumler_nazli.csv: Ikinci bilgisayara ait 89 olcum
- a3_canli_sensor_durumlari.csv: Canli takip sonuclari
- a3_canli_durum_gecisleri.csv: 600 durum gecisi

### PowerShell 5.1 kodlama sorunu

Senaryo karti olusturulurken Turkce karakterlerin
bozulmasini onlemek icin dosya Docker kapsayicisi
icerisinde olusturulabilir:

    docker compose exec araclar sh -c "python araclar/senaryo.py --grup B231210013 --sablon iot > kanit/senaryo.txt"

