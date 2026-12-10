@echo off
chcp 65001 >nul
REM ============================================================================
REM  DENEY 4 (Adim 9 ve 12): MongoDB servis deposu + pano  - yaklasik 3 dakika
REM ============================================================================
docker compose --profile servis up -d
timeout /t 10 /nobreak >nul
docker compose exec araclar python araclar/servis_mongo.py
docker compose exec araclar python araclar/pano.py --bir-kez
echo.
echo ==== BITTI. Simdi tarayicida su dosyayi acin:  C:\proje\BSM461_Proje\analiz\pano.html ====
start "" "%~dp0..\analiz\pano.html"
