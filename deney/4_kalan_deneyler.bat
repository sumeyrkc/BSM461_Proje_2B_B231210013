@echo off
chcp 65001 >nul
REM ============================================================================
REM  Kalan butun deneyler tek komutla (yaklasik 15 dakika):
REM    a) Atomik yazma deneyi (tekrar: yazmanin TAM ortasinda kesiliyor)
REM    b) MongoDB servis deposu + pano       (deney\2_servis_ve_pano.bat)
REM    c) Kirilma deneyleri                  (deney\3_kirilma.bat)
REM ============================================================================
echo.
echo ==== a) ATOMIK YAZMA DENEYI ====
docker compose exec spark spark-submit is/atomik_deney.py --asama hazirla
docker compose exec spark spark-submit is/atomik_deney.py --asama kes --hedef parquet
docker compose exec spark spark-submit is/atomik_deney.py --asama kes --hedef delta
docker compose exec spark spark-submit is/atomik_deney.py --asama kontrol
call "%~dp02_servis_ve_pano.bat"
call "%~dp03_kirilma.bat"
echo.
echo ==== HEPSI BITTI ====
