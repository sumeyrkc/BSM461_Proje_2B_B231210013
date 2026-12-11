# İkinci Bilgisayar Deneyleri ve A3 Canlı Sensör Takibi

**Hazırlayan:** Nazlı Nur Teke  

**Grup:** B231210013  

**Şube:** 2B  

**Tarih:** 11.12.2026

## 1. README Kurulum Testi

Proje GitHub üzerinden ikinci bilgisayara indirildi ve README dosyasındaki ilk dört adım sırasıyla uygulandı.

Kafka, S3, DuckDB, Spark ve Delta Lake doğrulama testleri başarılı oldu.

### Karşılaşılan sorunlar ve çözümleri

- PowerShell 5.1 ile senaryo kartı oluşturulurken Türkçe karakterler bozuldu. Dosya Docker kapsayıcısının içerisinde oluşturularak sorun çözüldü.

- Önceki Docker projesinin verileriyle karışmaması için COMPOSE_PROJECT_NAME ortam değişkeni bsm461nazli olarak ayarlandı.

- A3 kodunun ilk sürümünde Spark kapsayıcısına manuel PyMongo kurulumu gerekiyordu. Yeni sürüm mevcut araçlar kapsayıcısında çalıştırılarak bu ek kurulum gereksinimi kaldırıldı.

Bunların dışında README dosyasının ilk dört adımında çalışmayı engelleyen bir sorunla karşılaşılmadı.

## 2. Toplu Veri Deneyi

| Ölçüm | Sonuç |

|---|---:|

| Ham kayıt | 3000000 |

| Tekrar kayıt | 5895 |

| Karantinaya alınan kayıt | 4671 |

| Düzeltilen boş bölge | 1219 |

| Temiz kayıt | 2989434 |

| Toplam anomali | 12001 |

| Toplam sensör | 200 |

### Dosya biçimi ve sıkıştırma karşılaştırması

| Biçim | Boyut |

|---|---:|

| JSON | 430.6 MB |

| Parquet Snappy | 42.1 MB |

| Parquet Zstd | 36.6 MB |

| Parquet Gzip | 36.5 MB |

### Join performansı

| Yöntem | Süre |

|---|---:|

| Broadcast Join | 0.26 saniye |

| Sort-Merge Join | 0.79 saniye |

Bu deneyde Broadcast Join yaklaşık 3.04 kat daha hızlı sonuç verdi.

Kayıp yüzdesi hesaplanırken medyan ölçüm sayısı referans alındığından bazı sensörlerde negatif değerler oluşmaktadır. Bu değerler gerçek negatif veri kaybı değil, referans değerin üzerinde ölçüm alınmasını ifade etmektedir.

## 3. Atomik Yazma Deneyi

Başlangıç kayıt sayısı: 2989434.

Yazma işlemi kesintiye uğratıldığında normal Parquet tablosu okunamadı.

Delta Lake ise önceki başarılı sürümünü ve 2989434 kaydı korudu.

Bu deney Delta Lake işlem günlüğünün kesintiye karşı sağladığı atomik yazma korumasını göstermektedir.

Kanıt: 11_atomik_yazma.png

## 4. Kafka Kırılma Deneyi

Kafka konusu 6 bölümden oluşmaktadır.

Gönderilen olay sayısı: 23284.

| Bölüm | Son offset |

|---|---:|

| P0 | 3904 |

| P1 | 3861 |

| P2 | 4806 |

| P3 | 4242 |

| P4 | 2890 |

| P5 | 3640 |

| Toplam | 23343 |

Offset toplamı, üreticinin bildirdiği olay sayısından 59 fazladır.

Üretici tarafından gönderilen tekrarlar bu farkın olası nedenidir. Offset toplamı tek başına sıfır veri kaybını kanıtlamaz.

Kanıt: 12_kafka_kirilma.png

## 5. Tepe Yük Deneyi

| Ölçüm | Sonuç |

|---|---:|

| Hedef olay/saniye | 2000 |

| Gönderilen olay | 116568 |

| Sayıma giren olay | 115859 |

| Sayım farkı | 709 |

| Sayım farkı oranı | %0.61 |

| Anomali sensör-pencere sayısı | 200 |

| Ölçülen p95 gecikme | 9.6 saniye |

Sayım farkı oranı senaryo kartındaki %1 sınırının altında kalmıştır.

Gecikme değeri Delta tablosundaki ölçümlerden elde edilmiştir. İlk uyarının uçtan uca gecikmesiyle birebir aynı olmayabilir. Canlı uyarı kayıtlarında 13.5 ve 21.7 saniyelik gecikmeler de gözlemlenmiştir.

Kanıt: 13_tepe_yuk.png

## 6. MongoDB Servis Deposu

Her erişim deseni 1000 kez ölçüldü.

| Erişim deseni | p50 | p99 |

|---|---:|---:|

| E1 - Sensör kartı | 0.17 ms | 0.38 ms |

| E2 - Bölgenin en sorunlu 5 sensörü | 0.21 ms | 0.63 ms |

| E3 - Bölgenin 24 saat eğrisi | 0.25 ms | 0.60 ms |

E2 sorgu planı: IXSCAN.

Bütün p99 değerleri senaryo kartındaki 200 ms sınırının altında kaldı.

### Dashboard

MongoDB sonuçlarından sıcaklık ve anomali panosu oluşturuldu.

Deney betiğinde pano bir defa oluşturulmaktadır. Tarayıcının otomatik yenilenmesi tek başına MongoDB verilerinin sürekli güncellendiğini göstermez.

Kanıtlar:

- 14_mongodb_performans.png

- 15a_dashboard_sicaklik.png

- 15b_dashboard_anomali.png

- 16_canli_anomali_uyarilari.png

## 7. Yüzde 30 Geç Veri Deneyi

| Ölçüm | Sonuç |

|---|---:|

| Gönderilen olay | 34982 |

| Sayıma giren olay | 26442 |

| Sayım farkı | 8540 |

| Sayım farkı oranı | %24.41 |

| Anomali sensör-pencere sayısı | 69 |

| Ölçülen p95 gecikme | 11.9 saniye |

Geç veri oranı yükseldiğinde 2 dakikalık watermark nedeniyle olayların sayıma dahil edilmeme riski artmaktadır.

Bu deney normal senaryo koşullarının dışında gerçekleştirilen bir stres testidir.

Kanıt: 18_gec_veri_deneyi.png

## 8. Çökme ve Yeniden Başlatma

| Ölçüm | Sonuç |

|---|---:|

| Gönderilen olay | 29072 |

| Sayıma giren olay | 29072 |

| Sayım farkı | 0 |

| Ölçülen p95 gecikme | 40.6 saniye |

| Ölçülen maksimum gecikme | 45.6 saniye |

Yeniden başlatma sonrasında sayım farkı oluşmadı. Ancak 30 saniyelik uyarı süresi hedefi aşıldı.

Gönderilen ve sayılan olay sayılarının eşitliği, tek başına olay kimliği düzeyinde tam bir kez işleme garantisinin kesin kanıtı değildir.

Kanıt: 19_cokme_yeniden_baslatma.png

## 9. TX-200 Anomali Bulgusu

| Model | Sensör sayısı | Ölçüm | Anomali | Anomali oranı |

|---|---:|---:|---:|---:|

| TX-200 | 25 | 358275 | 4196 | %1.1712 |

| SN-12 | 39 | 590051 | 1805 | %0.3059 |

| SN-10 | 49 | 743156 | 2228 | %0.2998 |

| TX-100 | 54 | 802409 | 2362 | %0.2944 |

| KM-5 | 33 | 495543 | 1410 | %0.2845 |

TX-200 modelindeki anomali oranı diğer modellerin birleşik anomali oranından yaklaşık 3.95 kat daha yüksektir.

Bu bulgu sentetik veri setine aittir. Gerçek fiziksel sensörlerin güvenilirliği hakkında doğrudan bir sonuç oluşturmaz.

Kanıt: 20_tx200_anomali_orani.png

## 10. A3 Sessiz Sensör Analizi

Kaynak kod: `is/sessiz_sensor.py`

### 10.1. İlk sürüm: Delta üzerinden anlık analiz

İlk sürüm Delta akış tablosundaki son Kafka mesaj zamanlarını kullanarak sensörlerin durumlarını bir defa hesaplamıştır.

Sessizlik eşiği: 60 saniye.

| Durum | Sensör sayısı |

|---|---:|

| Toplam | 200 |

| Aktif | 0 |

| Sessiz | 199 |

| Hiç görülmedi | 1 |

Hiç görülmeyen sensör: sensor-038.

Veri üreticisi kapalıyken test yapıldığından aktif sensör bulunmaması beklenen bir sonuçtur.

İlk sürümde MongoDB'ye 200 sensör durum belgesi kaydedilmiştir.

Bu sürüm sürekli çalışan bir takip sistemi olmadığı için ikinci sürüm geliştirilmiştir.

Eski deney kanıtları:

- 21_sessiz_sensor_sonuclari.png

- 22_mongodb_sensor_durumlari.png

- a3_sensor_durumlari.csv

### 10.2. İkinci sürüm: Gerçek zamanlı Kafka takibi

Yeni A3 kodu doğrudan Kafka mesajlarını tüketmektedir.

Mimari:

Kafka -> Python Consumer -> Sensör Durum Analizi -> MongoDB ve CSV

Sensör listesi S3 üzerinden alınmaktadır.

Her sensör için en son Kafka mesaj zamanı saklanmaktadır.

Yeni mesaj gelmese bile sensör durumları düzenli olarak kontrol edilmektedir.

| Parametre | Değer |

|---|---|

| Kafka konusu | sensorler-nazli-a3 |

| Kafka bölüm sayısı | 6 |

| Sensör sayısı | 200 |

| Sessizlik eşiği | 60 saniye |

| Kontrol aralığı | 5 saniye |

| Üretici hedef hızı | 200 olay/saniye |

| Üretici çalışma süresi | 120 saniye |

| MongoDB veritabanı | bsm461 |

| MongoDB koleksiyonu | sensor_durumlari |

### 10.3. Sensör durumları

- HIC_GORULMEDI: Takip oturumu boyunca henüz mesaj alınmamış sensör.

- AKTIF: Son Kafka mesajı 60 saniyeden daha yeni olan sensör.

- SESSIZ: Son Kafka mesajının üzerinden en az 60 saniye geçmiş sensör.

### 10.4. Canlı deney sonuçları

Aşağıdaki sonuçlar 11.12.2026 tarihinde ikinci bilgisayarda gerçekleştirilen canlı deneyden alınmıştır.

Saatler UTC olarak gösterilmiştir.

| Saat | Aktif | Sessiz | Hiç görülmedi | Geçerli mesaj | Geçersiz mesaj |

|---|---:|---:|---:|---:|---:|

| 12:23:32 | 0 | 0 | 200 | 0 | 0 |

| 12:25:03 | 200 | 0 | 0 | 3490 | 1 |

| 12:27:44 | 123 | 77 | 0 | 23341 | 9 |

| 12:34:17 | 0 | 200 | 0 | 23341 | 9 |

Bütün aşamalarda MongoDB'de 200 sensör durum belgesi bulunmuştur.

Üretici çalışırken 200 sensörün tamamı aktif duruma geçmiştir.

Veri üretimi sona erdikten sonra sensörler 60 saniyelik sessizlik eşiğine göre sessiz olarak sınıflandırılmıştır.

### 10.5. Durum geçişlerinin doğrulanması

CSV dosyasındaki durum geçişleri PowerShell ile gruplandırılarak doğrulanmıştır.

| Önceki durum | Yeni durum | Geçiş sayısı |

|---|---|---:|

| BASLANGIC | HIC_GORULMEDI | 200 |

| HIC_GORULMEDI | AKTIF | 200 |

| AKTIF | SESSIZ | 200 |

| Toplam | | 600 |

200 sensörün tamamının aktif duruma geçtiği ve daha sonra sessiz olarak sınıflandırıldığı gözlemlenmiştir.

Son durumda 200 sensörün tamamı SESSIZ durumundadır.

### 10.6. Yeni deney kanıtları

#### Bütün sensörler aktif

![200 aktif sensor](23_a3_canli_aktif_sensorler.png)

#### Aktiften sessize geçiş

![123 aktif ve 77 sessiz sensor](24_a3_aktif_sessiz_gecis.png)

#### Bütün sensörler sessiz

![200 sessiz sensor](25_a3_tum_sensorler_sessiz.png)

CSV sonuçları:

- `kanit/nazli-pc/a3_canli_sensor_durumlari.csv`

- `kanit/nazli-pc/a3_canli_durum_gecisleri.csv`

### 10.7. A3 çalıştırma komutları

Ön koşul: Toplu veri üretimi tamamlanmış ve S3 üzerinde sensör boyut dosyası oluşturulmuş olmalıdır.

Docker servislerini başlatma:

```powershell

docker compose --profile servis up -d

```

Kafka konusu oluşturma:

```powershell

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sensorler-nazli-a3 --partitions 6 --replication-factor 1

```

A3 takibini başlatma:

```powershell

docker compose exec araclar python -u is/sessiz_sensor.py --konu sensorler-nazli-a3 --esik 60 --aralik 5 --etiket canli

```

Ayrı bir terminalde üreticiyi başlatma:

```powershell

docker compose exec araclar python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 120 --konu sensorler-nazli-a3

```

Üretici sona erdikten sonra sensörlerin sessizlik durumuna geçmesi gözlemlenir. A3 programı Ctrl+C ile durdurulur.

### 10.8. Teknik sınırlamalar

- A3 doğrudan Kafka üzerinden çalışan bağımsız bir Python tüketicisidir.

- A1 ve A2 Spark Structured Streaming işlemlerinden ayrıdır.

- A3 yalnızca kendi takip oturumunda aldığı mesajları değerlendirir.

- A3 yeniden başlatıldığında önceki takip durumunu otomatik olarak yüklemez.

- A3 için kalıcı checkpoint mekanizması bulunmamaktadır.

- Kafka zaman damgası esas alınmaktadır.

- Sessiz sensör tespiti fiziksel arızanın kesin kanıtı değildir; iletişim kesintisi veya veri üreticisinin durması da aynı duruma neden olabilir.

- Aynı deney etiketiyle yeniden çalıştırıldığında ilgili canlı CSV kanıtları yeniden yazılır.

- Yeni A3 sonuçları mevcut dashboard ile henüz bütünleştirilmemiştir.

## 11. Genel Değerlendirme

Ortak proje ikinci bilgisayarda başarıyla çalıştırılmıştır.

Toplu veri analizi, atomik yazma, Kafka kırılma, tepe yük, geç veri, yeniden başlatma ve MongoDB deneyleri gerçekleştirilmiştir.

TX-200 modelinin anomali oranı diğer modellerle karşılaştırılmıştır.

A3 sessiz sensör takip sistemi geliştirilmiş, ilk sürümün teknik sınırlamaları tespit edilmiş ve gerçek zamanlı Kafka tüketicisi kullanan ikinci sürüm hazırlanmıştır.

Canlı deneyde 200 sensörün tamamının aktif duruma ve daha sonra sessiz duruma geçtiği CSV kayıtları ve ekran görüntüleriyle doğrulanmıştır.

İki bilgisayarın ölçüm sonuçları ayrı ayrı değerlendirilmelidir. Ortak ölçüm dosyası ile ikinci bilgisayarda oluşturulan ölçümler birbirine karıştırılmamalıdır.

## 12. Katkı ve Yapay Zekâ Kullanım Beyanı

Projenin ikinci bilgisayarda kurulması, deneylerin gerçekleştirilmesi, ekran görüntülerinin alınması, A3 kodunun geliştirilmesi ve sonuçların doğrulanması çalışmalarına Nazlı Nur Teke katkı sağlamıştır.

A3 kodunun hazırlanmasında, hata analizinde, PowerShell komutlarının oluşturulmasında ve deney sonuçlarının belgelenmesinde ChatGPT yardımından yararlanılmıştır.

Belirtilen deneyler kendi bilgisayarımda gerçekleştirilmiş ve sonuçlar terminal çıktıları, CSV dosyaları ve ekran görüntüleriyle doğrulanmıştır.


