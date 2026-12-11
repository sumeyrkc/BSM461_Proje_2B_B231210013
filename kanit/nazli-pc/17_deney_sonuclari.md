\# İkinci Bilgisayar Deneyleri



Hazırlayan: Nazlı Nur Teke

Grup: B231210013

Şube: 2B

Tarih: 11.12.2026



\## 1. README Kurulum Testi



Projeyi GitHub üzerinden kendi bilgisayarıma

indirdim ve README dosyasındaki ilk dört

adımı sırasıyla uyguladım.



Kafka, S3, DuckDB, Spark ve Delta Lake

doğrulama testleri başarılı oldu.



Karşılaştığım sorunlar:



\- PowerShell 5.1 ile senaryo kartı oluşturulurken

&#x20; Türkçe karakterler bozuldu. Dosyayı Docker

&#x20; kapsayıcısı içinde oluşturarak çözdüm.

\- Önceki Docker projemin verileriyle karışmaması

&#x20; için COMPOSE\_PROJECT\_NAME değişkenini

&#x20; bsm461nazli olarak ayarladım.



Bunların dışında ilk dört adımda çalışmayı

engelleyen bir sorunla karşılaşmadım.



\## 2. Toplu Veri Deneyi



Ham kayıt: 3000000

Tekrar kayıt: 5895

Karantinaya alınan: 4671

Düzeltilen boş bölge: 1219

Temiz kayıt: 2989434

Toplam anomali: 12001



JSON boyutu: 430.6 MB

Snappy boyutu: 42.1 MB

Zstd boyutu: 36.6 MB

Gzip boyutu: 36.5 MB



Broadcast join: 0.26 saniye

Sort-Merge join: 0.79 saniye



Broadcast join yaklaşık 3.04 kat daha

hızlı sonuç verdi.



\## 3. Atomik Yazma Deneyi



Başlangıç kayıt sayısı: 2989434



Yazma işlemini kesintiye uğrattığımızda

normal Parquet tablosu okunamadı.



Delta Lake ise önceki başarılı sürümünü

ve 2989434 kaydı korudu.



\## 4. Kafka Kırılma Deneyi



Gönderilen olay: 23284



Bölüm son offsetleri:

P0: 3904

P1: 3861

P2: 4806

P3: 4242

P4: 2890

P5: 3640



Toplam son offset: 23343



Offset toplamı, üreticinin bildirdiği

olay sayısından 59 fazladır.



Üretici tarafından gönderilen tekrarlar

bu farkın olası nedenidir. Offset toplamı

tek başına sıfır veri kaybını kanıtlamaz.



\## 5. Tepe Yük Deneyi



Hedef: saniyede 2000 olay



Gönderilen olay: 116568

Sayıma giren olay: 115859

Sayıma girmeyen olay: 709

Sayıma girmeyen oran: %0.61



Anomali uyarısı: 200 sensör-pencere

Ölçülen p95 uyarı gecikmesi: 9.6 saniye



\## 6. MongoDB Servis Deposu



Her erişim deseni 1000 kez ölçüldü.



E1 p50: 0.17 ms

E1 p99: 0.38 ms



E2 p50: 0.21 ms

E2 p99: 0.63 ms



E3 p50: 0.25 ms

E3 p99: 0.60 ms



E2 sorgu planı: IXSCAN



Bütün p99 değerleri senaryo kartındaki

200 ms sınırının altında kaldı.



\## 7. Yüzde 30 Geç Veri Deneyi



Gönderilen olay: 34982

Sayıma giren olay: 26442

Sayıma girmeyen olay: 8540

Sayıma girmeyen oran: %24.41



Anomali uyarısı: 69 sensör-pencere

Ölçülen p95 gecikme: 11.9 saniye



Geç veri oranı yükseldiğinde 2 dakikalık

watermark nedeniyle veri kaybı riski

artmaktadır.



\## 8. Çökme ve Yeniden Başlatma



Gönderilen olay: 29072

Sayıma giren olay: 29072

Sayıma girmeyen olay: 0



Ölçülen p95 gecikme: 40.6 saniye

Ölçülen maksimum gecikme: 45.6 saniye



Yeniden başlatma sonrasında sayım farkı

oluşmadı. Ancak 30 saniyelik uyarı süresi

hedefi aşıldı.



\## 9. TX-200 Anomali Bulgusu



TX-200: %1.1712

SN-12: %0.3059

SN-10: %0.2998

TX-100: %0.2944

KM-5: %0.2845



TX-200 modelinde 358275 ölçüm ve

4196 anomali bulunmaktadır.



TX-200 anomali oranı diğer modellerin

birleşik anomali oranından yaklaşık

3.95 kat daha yüksektir.



Bu bulgu sentetik veri setine aittir.



\## 10. A3 Sessiz Sensör Analizi



Eklenen kod: is/sessiz\_sensor.py



Sessizlik eşiği: 60 saniye

Toplam sensör: 200

Aktif: 0

Sessiz: 199

Hiç görülmeyen: 1



Hiç görülmeyen sensör: sensor-038



Diğer 199 sensör sessiz olarak belirlendi.



MongoDB:

Veritabanı: bsm461

Koleksiyon: sensor\_durumlari

Toplam belge: 200



Veri üreticisi kapalıyken test yapıldığı

için aktif sensör bulunmaması beklenmektedir.



A3, Delta tablosunu anlık olarak sorgular.

Sürekli çalışan bağımsız bir streaming

sorgusu değildir. Aktiften sessize geçiş

ayrıca test edilmemiştir.



Sonuç dosyası:

kanit/nazli/a3\_sensor\_durumlari.csv



\## 11. Genel Değerlendirme



Ortak projenin ikinci bilgisayarda

çalıştırılması başarılı olmuştur.



Deney sonuçlarımı, ekran görüntülerimi

ve geliştirdiğim A3 kodunu ortak

GitHub deposuna ekledim.



A3 kodunun hazırlanmasında ve deney

sonuçlarının belgelenmesinde ChatGPT

yardımından yararlandım.



Deneyler kendi bilgisayarımda

gerçekleştirilmiştir.

