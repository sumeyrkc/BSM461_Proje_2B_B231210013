# -*- coding: utf-8 -*-
"""Z10 — İki toplu soruyu cevaplayan grafikler (toplu_iot.py'nin analiz/*.csv çıktılarından).
Çalıştırma: python analiz/grafikler.py   (pandas + matplotlib gerekir; proje kökünden)
"""
import pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
RENK = ["#2a6fdb", "#e4572e", "#17a398", "#f3a712", "#8e44ad", "#5d6d7e", "#c0392b"]

# ── Grafik 1 · T1: bölge × saat sıcaklık ─────────────────────────────────
t1 = pd.read_csv("analiz/t1_bolge_saat_sicaklik.csv").dropna(subset=["bolge"])
p = t1.pivot(index="saat", columns="bolge", values="ort_sicaklik")
p = p[p.mean().sort_values(ascending=False).index]
fig, ax = plt.subplots(figsize=(9, 4.6))
for i, b in enumerate(p.columns):
    ax.plot(p.index, p[b], marker="o", ms=3, lw=2, color=RENK[i % 7], label=b)
ax.set_xticks(range(0, 24, 2)); ax.set_xlabel("Günün saati (Türkiye saati)"); ax.set_ylabel("Ortalama sıcaklık (°C)")
ax.set_title("Şekil 1 · Bölgelere göre günün saatine bağlı ortalama sıcaklık (14 gün, 2.989.441 ölçüm)", loc="left", fontsize=11)
ax.legend(ncol=4, fontsize=8, frameon=False, loc="upper left"); ax.grid(axis="y", alpha=.3)
fig.tight_layout(); fig.savefig("analiz/grafik-1-bolge-saat-sicaklik.png", dpi=160)

# ── Grafik 2 · T2: sensör başına veri kaybı ──────────────────────────────
t2 = pd.read_csv("analiz/t2_sensor_kayip_anomali.csv").sort_values("kayip_yuzde", ascending=False).reset_index(drop=True)
renk = ["#e4572e" if k > 15 else ("#f3a712" if k > 3 else "#9aa5b1") for k in t2.kayip_yuzde]
fig, ax = plt.subplots(figsize=(9, 4.2))
ax.bar(range(len(t2)), t2.kayip_yuzde, color=renk, width=1.0)
ax.axhline(0, color="#333", lw=.6)
ax.set_xlabel("Sensörler (kayba göre sıralı, 200 sensör)"); ax.set_ylabel("Veri kaybı (% , gün medyanına göre)")
ax.set_title("Şekil 2 · Sensör başına veri kaybı: 15 sensör ~%31, 10 sensör %6–9 kaybediyor", loc="left", fontsize=11)
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color="#e4572e", label="> %15 kayıp"), Patch(color="#f3a712", label="%3–15 kayıp"),
                   Patch(color="#9aa5b1", label="normal")], frameon=False)
fig.tight_layout(); fig.savefig("analiz/grafik-2-sensor-veri-kaybi.png", dpi=160)

# ── Grafik 3 · T2: anomali — model × saat ────────────────────────────────
m = pd.read_csv("analiz/t2_anomali_model_saat.csv").pivot(index="model", columns="saat", values="count").fillna(0)
fig, ax = plt.subplots(figsize=(9, 3.2))
im = ax.imshow(m.values, aspect="auto", cmap="Reds")
ax.set_yticks(range(len(m.index))); ax.set_yticklabels(m.index); ax.set_xticks(range(0, 24, 2))
ax.set_xlabel("Günün saati (Türkiye saati)")
ax.set_title("Şekil 3 · Anomali sayısı (titreşim > 1.0): model × saat — TX-200 belirli saatlerde patlıyor", loc="left", fontsize=11)
fig.colorbar(im, ax=ax, label="anomali (14 gün)")
fig.tight_layout(); fig.savefig("analiz/grafik-3-anomali-model-saat.png", dpi=160)
print("grafikler yazıldı: analiz/grafik-1..3.png")
