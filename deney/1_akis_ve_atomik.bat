@echo off
chcp 65001 >nul
REM ============================================================================
REM  DENEY 1-3 (Adim 10.4 ve 11.4-11.5) - tek komutla, yaklasik 15 dakika
REM    1) Watermark deneyi: gec veri orani 0.3   (Z8)
REM    2) Yeniden baslatma (cokme) deneyi        (Z8 teslim garantisi)
REM    3) Atomik yazma deneyi: Parquet vs Delta  (Z7)
REM  Calistirma: proje klasorunde  deney\1_akis_ve_atomik.bat
REM ============================================================================
set K=docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092

echo.
echo ==== 1/3 WATERMARK DENEYI: olaylarin yuzde 30u gec ====
%K% --create --if-not-exists --topic sensorler-g30 --partitions 6
docker compose exec -d araclar sh -c "python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 180 --gec-orani 0.3 --konu sensorler-g30 > kanit/uretici-gec30.log 2>&1"
docker compose exec spark spark-submit is/akis_iot.py --etiket gec30 --konu sensorler-g30 --baslangic earliest --sure 270
docker compose exec spark spark-submit is/akis_say.py --etiket gec30 --uretici-log kanit/uretici-gec30.log --not "gec orani 0.3"

echo.
echo ==== 2/3 YENIDEN BASLATMA DENEYI: is 60 s sonra COKUYOR, sonra yeniden basliyor ====
%K% --create --if-not-exists --topic sensorler-yb --partitions 6
docker compose exec -d araclar sh -c "python araclar/uretici.py --grup B231210013 --sablon iot --hiz 200 --sure 150 --gec-orani 0 --konu sensorler-yb > kanit/uretici-yeniden.log 2>&1"
docker compose exec spark spark-submit is/akis_iot.py --etiket yeniden --konu sensorler-yb --baslangic earliest --coz 60
echo.
echo ---- is coktu. 10 s sonra AYNI checkpoint ile yeniden baslatiliyor ----
timeout /t 10 /nobreak >nul
docker compose exec spark spark-submit is/akis_iot.py --etiket yeniden --konu sensorler-yb --baslangic earliest --sure 180
docker compose exec spark spark-submit is/akis_say.py --etiket yeniden --uretici-log kanit/uretici-yeniden.log --not "gec veri 0 - cokme ve yeniden baslatma sonrasi"

echo.
echo ==== 3/3 ATOMIK YAZMA DENEYI ====
docker compose exec spark spark-submit is/atomik_deney.py --asama hazirla
docker compose exec spark spark-submit is/atomik_deney.py --asama kes --hedef parquet
docker compose exec spark spark-submit is/atomik_deney.py --asama kes --hedef delta
docker compose exec spark spark-submit is/atomik_deney.py --asama kontrol

echo.
echo ==== BITTI. Butun sayilar kanit\olcumler.csv dosyasinda ====
