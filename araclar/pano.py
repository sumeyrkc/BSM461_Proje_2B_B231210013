# -*- coding: utf-8 -*-
"""ADIM 12 — Pano (Z9, şablon 3): servis deposundan (MongoDB) okuyup analiz/pano.html dosyasını üretir.

  docker compose exec araclar python araclar/pano.py            # her 60 s'de yeniden üretir (Ctrl+C ile dur)
  docker compose exec araclar python araclar/pano.py --bir-kez  # tek sefer
Sayfa tarayıcıda kendini 60 s'de bir yeniler (meta refresh). Grafikler: Chart.js.
"""
import argparse, json, sys, time
from datetime import datetime
from pymongo import MongoClient
sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES

ap = argparse.ArgumentParser(); ap.add_argument("--bir-kez", action="store_true"); a = ap.parse_args()
db = MongoClient(MONGO_ADRES)["bsm461"]
RENK = ["#2a6fdb", "#e4572e", "#17a398", "#f3a712", "#8e44ad", "#5d6d7e", "#c0392b"]


def uret():
    bolgeler = sorted(db.bolge_saat.distinct("bolge"))
    egri = [{"label": b, "data": [d["ort_sicaklik"] for d in db.bolge_saat.find({"bolge": b}).sort("saat", 1)],
             "borderColor": RENK[i % 7], "fill": False, "tension": .3} for i, b in enumerate(bolgeler)]
    kayip = list(db.sensorler.find({}, {"kayip_yuzde": 1}).sort("kayip_yuzde", -1).limit(20))
    model = list(db.sensorler.aggregate([{"$group": {"_id": "$model", "anomali": {"$sum": "$anomali"}, "n": {"$sum": 1}}},
                                         {"$sort": {"_id": 1}}]))
    html = f"""<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8"><meta http-equiv="refresh" content="60">
<title>Sensör ağı panosu</title><script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>body{{font-family:system-ui;margin:24px;background:#f6f7f9}}.k{{background:#fff;border-radius:10px;padding:16px;margin:12px 0;box-shadow:0 1px 3px #0002}}
.g{{display:grid;grid-template-columns:1fr 1fr;gap:12px}}h1{{margin:0}}small{{color:#666}}</style></head><body>
<h1>Sensör ağı panosu · grup B231210013</h1><small>Kaynak: MongoDB (bsm461) · üretildi {datetime.now():%Y-%m-%d %H:%M:%S} · sayfa 60 s'de bir yenilenir</small>
<div class="k"><h3>Bölgelere göre günün saatine bağlı ortalama sıcaklık (°C, Türkiye saati)</h3><canvas id="c1" height="90"></canvas></div>
<div class="g"><div class="k"><h3>En çok veri kaybeden 20 sensör (%)</h3><canvas id="c2"></canvas></div>
<div class="k"><h3>Modele göre toplam anomali (titreşim &gt; 1.0)</h3><canvas id="c3"></canvas></div></div>
<script>
new Chart(c1,{{type:'line',data:{{labels:{list(range(24))},datasets:{json.dumps(egri, ensure_ascii=False)}}}}});
new Chart(c2,{{type:'bar',data:{{labels:{json.dumps([d['_id'] for d in kayip])},datasets:[{{label:'kayıp %',data:{json.dumps([d['kayip_yuzde'] for d in kayip])},backgroundColor:'#e4572e'}}]}},options:{{indexAxis:'y'}}}});
new Chart(c3,{{type:'bar',data:{{labels:{json.dumps([d['_id'] for d in model])},datasets:[{{label:'anomali',data:{json.dumps([d['anomali'] for d in model])},backgroundColor:'#2a6fdb'}}]}}}});
</script></body></html>"""
    open("/kit/analiz/pano.html", "w", encoding="utf-8").write(html)
    print(f"  {datetime.now():%H:%M:%S} analiz/pano.html güncellendi")


while True:
    uret()
    if a.bir_kez:
        break
    time.sleep(60)
