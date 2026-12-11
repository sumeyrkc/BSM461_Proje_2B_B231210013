# Iki Bilgisayarin Deney Karsilastirmasi

Grup: B231210013
Sube: 2B
Bilgisayar 1: Sumeyra Akca
Bilgisayar 2: Nazli Nur Teke
Tarih: 11.12.2026

## 1. Delta Lake

| Olcum | Sumeyra | Nazli |
|---|---:|---:|
| V0 yazma suresi (s) | 10.1 | 10.7 |
| V1 MERGE suresi (s) | 5.9 | 6.6 |
| Delta dosya sayisi | 14 | 14 |
| V0 bos bolge | 1221 | 1219 |
| V1 bos bolge | 0 | 0 |

## 2. Atomik yazma

| Olcum | Sumeyra | Nazli |
|---|---:|---:|
| Baslangic kaydi | 2989441 | 2989434 |
| Kesinti sonrasi Parquet (son deney) | Okunamadi | Okunamadi |
| Kesinti sonrasi Delta | 2989441 | 2989434 |

Her iki bilgisayarda Delta onceki basarili
surumdeki kayitlarini korumustur.

Sumeyra'nin ilk atomik deneyinde Parquet
okunabilmis, sonraki deneyinde okunamamistir.

## 3. MongoDB

| Olcum | Sumeyra | Nazli |
|---|---:|---:|
| E1 p50 (ms) | 0.28 | 0.17 |
| E1 p99 (ms) | 0.41 | 0.38 |
| E2 p50 (ms) | 0.32 | 0.21 |
| E2 p99 (ms) | 0.45 | 0.63 |
| E3 p50 (ms) | 0.36 | 0.25 |
| E3 p99 (ms) | 0.55 | 0.60 |
| Sorgu plani | IXSCAN | IXSCAN |

Tum p99 degerleri 200 ms hedefinin altindadir.

## 4. Tepe yuk

| Olcum | Sumeyra | Nazli |
|---|---:|---:|
| Gonderilen olay | 116576 | 116568 |
| Sayilan olay | 115903 | 115859 |
| Sayim farki | 673 | 709 |
| Sayim farki yuzdesi | 0.58 | 0.61 |
| Anomali sensor-pencere | 239 | 200 |
| p50 gecikme (s) | 14.6 | 9.6 |
| p95 gecikme (s) | 16.0 | 9.6 |
| Maksimum gecikme (s) | 16.0 | 9.6 |

## 5. Yuzde 30 gec veri

| Olcum | Sumeyra | Nazli |
|---|---:|---:|
| Gonderilen olay | 34988 | 34982 |
| Sayilan olay | 27180 | 26442 |
| Sayim farki | 7808 | 8540 |
| Sayim farki yuzdesi | 22.32 | 24.41 |
| Anomali sensor-pencere | 82 | 69 |
| p50 gecikme (s) | 10.2 | 8.6 |
| p95 gecikme (s) | 17.8 | 11.9 |
| Maksimum gecikme (s) | 18.5 | 13.4 |

## 6. Cokme ve yeniden baslatma

| Olcum | Sumeyra | Nazli |
|---|---:|---:|
| Gonderilen olay | 29123 | 29072 |
| Sayilan olay | 29123 | 29072 |
| Sayim farki | 0 | 0 |
| Anomali sensor-pencere | 66 | 63 |
| p50 gecikme (s) | 4.4 | 7.1 |
| p95 gecikme (s) | 50.8 | 40.6 |
| Maksimum gecikme (s) | 52.8 | 45.6 |

## 7. Genel degerlendirme

- Proje iki bilgisayarda da basariyla calistirilmistir.
- Delta Lake kesinti sonrasi kayitlarini korumustur.
- MongoDB p99 hedefi iki bilgisayarda da saglanmistir.
- Tepe yukte sayim farki yuzde 1 sinirinin altindadir.
- Yuzde 30 gec veri stres testinde sayim farki artmistir.
- Yeniden baslatma deneyinde toplam sayim farki sifirdir.
- Yeniden baslatmada 30 saniyelik gecikme hedefi asilmisir.
- A3 canli takip deneyi Nazli'nin bilgisayarinda dogrulanmistir.
- 200 sensorun tamami aktif ve daha sonra sessiz duruma gecmistir.

## 8. Teknik sinirlamalar

Sayim esitligi tek basina olay kimligi duzeyinde
tam bir kez isleme garantisini kanitlamaz.

Gecikme olcumleri Delta tablosundan alinmistir.
Ilk uyarinin uctan uca gecikmesiyle ayni olmayabilir.

Nazli'nin tepe yuk deneyindeki canli uyari loglarinda
13.5 ve 21.7 saniyelik gecikmeler de gorulmustur.

Iki bilgisayarin donanimlari ve deney kosullari
tam olarak esitlenmediginden performans farklari
dogrudan donanim ustunlugu olarak yorumlanmamalidir.

## 9. Olcum kaynaklari

- kanit/olcumler.csv: 96 onceki olcum
- kanit/nazli-pc/olcumler_nazli.csv: 89 yeni olcum
- kanit/nazli-pc/17_deney_sonuclari.md
- kanit/nazli-pc/a3_canli_durum_gecisleri.csv
- kanit/nazli-pc/a3_canli_sensor_durumlari.csv
