"""
Fase 3 - Tarea 8: Graficos de validacion (todos a partir de resultados reales del pipeline).

F1 volumen_por_zona.png             volumen medido en raw/ por zona vs rango 100-500 MB
F2 kaggle_vs_global_dispersion.png  SST Kaggle vs ERSST global, misma celda/mes (C9)
F3 kaggle_vs_global_serie.png       media regional mensual Kaggle vs global y su diferencia (C9)
F4 oni_serie.png                    ONI propio 1854-presente con fases (Trabajo 3)
F5 oni_vs_cpc.png                   ONI propio vs ONI oficial NOAA CPC (C10)
F6 boya_vs_ersst.png                Q2: boya TAO 0N110W vs celda ERSST, 1997-1998
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import AGG, FIGURAS, RESULTADOS, cargar_json  # noqa: E402

import matplotlib  # noqa: E402
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

# Paleta de referencia (skill dataviz): categoricos en orden fijo; fases con semantica calida/fria
AZUL, NARANJA, AQUA = "#257de0", "#f47230", "#00b894"
TEXTO, TEXTO2, GRILLA, NEUTRO = "#191919", "#666666", "#e6e6e6", "#9c9c9c"
FASE_COLOR = {"El Nino": NARANJA, "La Nina": AZUL, "Neutral": NEUTRO}

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": GRILLA, "axes.labelcolor": TEXTO2,
    "xtick.color": TEXTO2, "ytick.color": TEXTO2, "axes.grid": True, "grid.color": GRILLA, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlecolor": TEXTO, "axes.titlesize": 12,
    "axes.titleweight": "bold", "axes.titlelocation": "left", "legend.frameon": False, "figure.dpi": 130,
    "lines.linewidth": 2, "savefig.bbox": "tight", "savefig.facecolor": "white"})


def guardar(fig, nombre):
    os.makedirs(FIGURAS, exist_ok=True)
    fig.savefig(os.path.join(FIGURAS, nombre))
    plt.close(fig)
    print("figura", nombre)


def f1_volumen():
    v = cargar_json(os.path.join(RESULTADOS, "volumen.json"))
    zonas = list(v["por_zona"])
    mb = [v["por_zona"][z]["MB"] for z in zonas]
    fig, ax = plt.subplots(figsize=(8, 3.2))
    izq = 0
    colores = {"tao": AQUA, "ersst_kaggle": NARANJA, "ersst_global": AZUL}
    for z, m in zip(zonas, mb):
        ax.barh([0], [m], left=izq, color=colores.get(z, NEUTRO), edgecolor="white", linewidth=2, height=0.5)
        if m > 40:
            ax.text(izq + m / 2, 0, f"{z}\n{m:.1f} MB", ha="center", va="center", color="white", fontsize=9)
        else:  # segmento angosto: etiqueta fuera de la barra con guia
            ax.annotate(f"{z} {m:.1f} MB", xy=(izq + m / 2, -0.25), xytext=(izq + m / 2 + 6, -0.5),
                        ha="left", va="center", color=TEXTO, fontsize=9,
                        arrowprops={"arrowstyle": "-", "color": TEXTO2, "linewidth": 0.8})
        izq += m
    for lim in (100, 500):
        ax.axvline(lim, color=TEXTO2, linestyle="--", linewidth=1)
        ax.text(lim + 4, 0.36, f"{'minimo' if lim == 100 else 'maximo'} {lim} MB", ha="left", color=TEXTO2, fontsize=9)
    ax.set_xlim(0, 560)
    ax.set_ylim(-0.75, 0.45)
    ax.set_yticks([])
    ax.set_xlabel("MB (10^6 bytes) medidos en data/raw/")
    ax.set_title(f"Volumen fuente verificado: {v['total_MB']:.1f} MB en {v['total_archivos']} archivos")
    ax.grid(axis="y", visible=False)
    guardar(fig, "F1_volumen_por_zona.png")


def f2_f3_kaggle():
    ruta = os.path.join(RESULTADOS, "c9", "muestra_kaggle_vs_global.parquet")
    if not os.path.exists(ruta):
        print("sin datos C9 (Kaggle)")
        return
    m = pd.read_parquet(ruta)
    fuentes = sorted(m["fuente"].unique())
    fig, axs = plt.subplots(1, len(fuentes), figsize=(5.2 * len(fuentes), 4.8), squeeze=False)
    for ax, f in zip(axs[0], fuentes):
        d = m[m["fuente"] == f]
        hb = ax.hexbin(d["sst_g"], d["sst_k"], gridsize=60, cmap="Blues", mincnt=1, bins="log")
        lo, hi = float(min(d.sst_g.min(), d.sst_k.min())), float(max(d.sst_g.max(), d.sst_k.max()))
        ax.plot([lo, hi], [lo, hi], color=NARANJA, linewidth=1.5, linestyle="--")
        ax.text(hi, hi, " 1:1", color=TEXTO2, va="bottom", ha="right")
        r = np.corrcoef(d.sst_g, d.sst_k)[0, 1]
        mae = (d.sst_k - d.sst_g).abs().mean()
        ax.set_title(f"{f.replace('ersst_kaggle_', 'Kaggle ')}\nr = {r:.5f}  |dif| media = {mae:.4f} °C")
        ax.set_xlabel("SST ERSST v5 global NCEI (°C)")
        ax.set_ylabel("SST extracto Kaggle (°C)")
        fig.colorbar(hb, ax=ax, label="celdas-mes (log)")
    fig.suptitle(f"Misma celda y mes: Kaggle vs ERSST v5 global (muestra n = {len(m):,})", x=0.01, y=1.04,
                 ha="left", fontweight="bold", color=TEXTO)
    fig.tight_layout()
    guardar(fig, "F2_kaggle_vs_global_dispersion.png")

    s = pd.read_parquet(os.path.join(RESULTADOS, "c9", "serie_kaggle_vs_global.parquet")).sort_values("fecha")
    fig, axs = plt.subplots(2, len(fuentes), figsize=(6.5 * len(fuentes), 5.5), squeeze=False,
                            gridspec_kw={"height_ratios": [3, 1.3]}, sharex="col")
    for j, f in enumerate(fuentes):
        d = s[s["fuente"] == f]
        d12 = d.set_index("fecha")[["sst_k", "sst_g"]].rolling(12, min_periods=12).mean()
        axs[0, j].plot(d12.index, d12["sst_g"], color=AZUL, label="ERSST global (NCEI)")
        axs[0, j].plot(d12.index, d12["sst_k"], color=NARANJA, linewidth=1.2, linestyle="--", label="Kaggle")
        axs[0, j].set_title(f.replace("ersst_kaggle_", "Kaggle ") + ": SST media regional (media movil 12 m)")
        axs[0, j].set_ylabel("°C")
        axs[0, j].legend(loc="upper left")
        axs[1, j].plot(d["fecha"], d["sst_k"] - d["sst_g"], color=TEXTO2, linewidth=1)
        axs[1, j].set_ylabel("Kaggle - global (°C)")
        axs[1, j].axhline(0, color=TEXTO, linewidth=0.8)
    guardar(fig, "F3_kaggle_vs_global_serie.png")


def f4_oni():
    e = pd.read_parquet(os.path.join(AGG, "enso_nino34")).sort_values("fecha")
    e = e[e["oni"].notna()]
    fig, ax = plt.subplots(figsize=(13, 4))
    x, y = e["fecha"].values, e["oni"].values
    ax.fill_between(x, 0.5, y, where=(e["fase"] == "El Nino").values, color=NARANJA, alpha=0.85, linewidth=0,
                    interpolate=False, step="mid")
    ax.fill_between(x, -0.5, y, where=(e["fase"] == "La Nina").values, color=AZUL, alpha=0.85, linewidth=0,
                    step="mid")
    ax.plot(x, y, color=TEXTO, linewidth=0.7)
    for u in (0.5, -0.5):
        ax.axhline(u, color=TEXTO2, linestyle="--", linewidth=0.8)
    ax.text(0.01, 0.97, "El Nino: ONI >= +0.5 durante >= 5 temporadas", transform=ax.transAxes, color=NARANJA,
            ha="left", va="top", fontweight="bold")
    ax.text(0.01, 0.03, "La Nina: ONI <= -0.5 durante >= 5 temporadas", transform=ax.transAxes, color=AZUL,
            ha="left", va="bottom", fontweight="bold")
    ax.set_ylim(min(-2.6, float(y.min()) - 0.4), max(3.4, float(y.max()) + 0.5))
    ax.set_ylabel("ONI (°C)")
    n = e["fase"].value_counts()
    ax.set_title(f"Indice Nino 3.4 / ONI calculado con Spark, {e.fecha.min():%Y-%m} a {e.fecha.max():%Y-%m} "
                 f"(El Nino {n.get('El Nino', 0)} m, La Nina {n.get('La Nina', 0)} m, Neutral {n.get('Neutral', 0)} m)")
    guardar(fig, "F4_oni_serie.png")


def f5_oni_cpc():
    ruta = os.path.join(RESULTADOS, "c9", "oni_vs_cpc.parquet")
    if not os.path.exists(ruta):
        return
    d = pd.read_parquet(ruta)
    d["fecha"] = pd.to_datetime(dict(year=d.anio, month=d.mes, day=1))
    fig, axs = plt.subplots(2, 1, figsize=(13, 5.5), sharex=True, gridspec_kw={"height_ratios": [3, 1.2]})
    axs[0].plot(d.fecha, d.oni_cpc, color=AZUL, label="ONI oficial NOAA CPC")
    axs[0].plot(d.fecha, d.oni, color=NARANJA, linewidth=1.1, linestyle="--", label="ONI de este pipeline")
    r = d.oni.corr(d.oni_cpc)
    conc = 100 * (d.fase == d.fase_cpc).mean()
    axs[0].set_title(f"Validacion externa del Trabajo 3: r = {r:.4f}, concordancia de fase = {conc:.1f}% "
                     f"({len(d)} meses)")
    axs[0].set_ylabel("°C")
    axs[0].legend(loc="upper left", ncol=2)
    axs[1].plot(d.fecha, d.oni - d.oni_cpc, color=TEXTO2, linewidth=1)
    axs[1].axhline(0, color=TEXTO, linewidth=0.8)
    axs[1].set_ylabel("propio - CPC")
    guardar(fig, "F5_oni_vs_cpc.png")


def f6_boya():
    ruta = os.path.join(RESULTADOS, "consultas.json")
    if not os.path.exists(ruta):
        return
    q = {c["id"]: c for c in cargar_json(ruta)["consultas"]}
    d = pd.DataFrame(q["Q2"]["resultado"])
    if d.empty:
        return
    d["fecha"] = pd.to_datetime(d["mes"] + "-01")
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.plot(d.fecha, d.sst_boya, color=AQUA, marker="o", markersize=5, label="Boya TAO 0N110W (in situ, media mensual)")
    ax.plot(d.fecha, d.sst_ersst, color=AZUL, marker="s", markersize=5, label="ERSST v5 celda " + d.celda.iloc[0])
    ax.set_ylabel("SST (°C)")
    ax.set_title(f"Q2: boya vs reconstruccion, El Nino 1997-98 (dif. media {d.diferencia.mean():+.2f} °C, "
                 f"r = {d.sst_boya.corr(d.sst_ersst):.3f})")
    ax.legend(loc="lower right")
    guardar(fig, "F6_boya_vs_ersst.png")


def f7_mapa_fase():
    """Anomalia media de SST por celda en El Nino y La Nina (Trabajo 2), Pacifico tropical y Sudamerica."""
    a = pd.read_parquet(os.path.join(AGG, "agg_ersst_fase"),
                        columns=["celda_id", "fase", "lat", "lon", "n_meses", "anom_prom"])
    a = a[a.anom_prom.notna()]
    a["w"] = a.anom_prom * a.n_meses
    g = a.groupby(["fase", "celda_id"]).agg(lat=("lat", "first"), lon=("lon", "first"),
                                             w=("w", "sum"), n=("n_meses", "sum")).reset_index()
    g["anom"] = g.w / g.n
    g = g[(g.lon >= -180) & (g.lon <= -30) & (g.lat >= -60) & (g.lat <= 30)]
    fig, axs = plt.subplots(1, 2, figsize=(14, 5.6), sharey=True)
    lim = 1.5
    lats = np.arange(-60, 32, 2.0)
    lons = np.arange(-180, -28, 2.0)
    for ax, fase in zip(axs, ("El Nino", "La Nina")):
        d = g[g.fase == fase]
        grid = np.full((len(lats), len(lons)), np.nan)
        for la, lo, v in zip(d.lat, d.lon, d.anom):
            i, j = int(round((la + 60) / 2)), int(round((lo + 180) / 2))
            if 0 <= i < len(lats) and 0 <= j < len(lons):
                grid[i, j] = v
        sc = ax.pcolormesh(np.append(lons, lons[-1] + 2) - 1, np.append(lats, lats[-1] + 2) - 1,
                           np.ma.masked_invalid(grid), cmap="RdBu_r", vmin=-lim, vmax=lim, shading="flat")
        ax.set_facecolor("#E9E6DF")  # tierra / sin dato
        ax.add_patch(plt.Rectangle((-170, -5), 50, 10, fill=False, edgecolor=TEXTO, linewidth=1.2))
        ax.text(-169, 6, "Nino 3.4", fontsize=9, color=TEXTO)
        ax.set_title(f"{fase} ({int(d.n.max())} meses)")
        ax.set_xlabel("Longitud (°)")
        ax.set_xlim(-182, -28)
        ax.set_ylim(-62, 32)
    axs[0].set_ylabel("Latitud (°)")
    fig.colorbar(sc, ax=axs, label="Anomalia media de SST (°C, base 1991-2020)", shrink=0.9)
    fig.suptitle("Trabajo 2: anomalia media por celda ERSST 2°x2° y fase ENSO, 1980-2026", x=0.01, y=1.0,
                 ha="left", fontweight="bold", color=TEXTO)
    guardar(fig, "F7_anomalia_por_fase.png")


if __name__ == "__main__":
    for f in (f1_volumen, f2_f3_kaggle, f4_oni, f5_oni_cpc, f6_boya, f7_mapa_fase):
        try:
            f()
        except FileNotFoundError as e:
            print("omitida", f.__name__, e)
