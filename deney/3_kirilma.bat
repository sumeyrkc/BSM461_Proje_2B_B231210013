@echo off
chcp 65001 >nul
REM ============================================================================
REM  DENEY 5-6 (Adim 14 - Z11, notun yuzde 20si) - yaklasik 10 dakika
REM    5) Kafka dugumu olurse ne olur?  (tek Kafka dugumu = tek kirilma noktasi)
REM    6) Yuk tepeye cikarsa ne olur?   (saniyede 2000 olay = ortalamanin 10 kati)
REM ============================================================================
set K=docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092

echo.
echo ==== 5/6 KAFKA KAPATMA DENEYI ====
%K% --create --if-not-exists --topic sensorler-kirilma --partitions 6
docker compose exec -d araclar sh -c "python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 120 --konu sensorler-kirilma > kanit/kirilma-kafka-uretici.log 2>&1"
echo Uretici calisiyor. 30 s sonra Kafka durdurulacak...
timeout /t 30 /nobreak >nul
echo [%time%] KAFKA DURDURULUYOR > kanit\kirilma-kafka-zaman.log
docker compose stop kafka
echo Kafka 45 s kapali kalacak...
timeout /t 45 /nobreak >nul
echo [%time%] KAFKA YENIDEN BASLATILIYOR >> kanit\kirilma-kafka-zaman.log
docker compose start kafka
echo Uretici bitene kadar bekleniyor (yaklasik 90 s)...
timeout /t 90 /nobreak >nul
echo [%time%] SON >> kanit\kirilma-kafka-zaman.log
echo.
echo ---- uretici ne gordu? ----
type kanit\kirilma-kafka-uretici.log
echo.
echo ---- Kafka'ya gercekten kac mesaj ulasti? (bolum:son ofset) ----
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler-kirilma > kanit\kirilma-kafka-ofsetler.txt
type kanit\kirilma-kafka-ofsetler.txt

echo.
echo ==== 6/6 TEPE YUK DENEYI: saniyede 2000 olay, 60 s ====
%K% --create --if-not-exists --topic sensorler-tepe --partitions 6
docker compose exec -d araclar sh -c "python araclar/uretici.py --grup B231210013 --sablon iot --hiz 2000 --sure 60 --konu sensorler-tepe > kanit/kirilma-tepe-uretici.log 2>&1"
docker compose exec spark spark-submit is/akis_iot.py --etiket tepe --konu sensorler-tepe --baslangic earliest --sure 180
docker compose exec spark spark-submit is/akis_say.py --etiket tepe --uretici-log kanit/kirilma-tepe-uretici.log --not "tepe yuk 2000/s"
type kanit\kirilma-tepe-uretici.log
echo.
echo ==== BITTI ====
