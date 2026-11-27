"""
Metricas complementarias para la presentacion (todas calculadas sobre la zona curada/agregada).

- Correlaciones de Pearson en TAO (SST vs temp. aire, viento zonal, humedad), pares completos.
- Picos del ONI por evento El Nino y su mes.
- Efecto de la climatologia: fases con climatologia movil (CPC, la del pipeline) vs fija 1991-2020.
- Extracto Kaggle Sudamerica: celdas, rango temporal y SST media por decada (tendencia).
- Verificacion de que ERSST_Brazil es subconjunto exacto de ERSST_South_America.
Salida: reports/results/metricas_presentacion.json
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import AGG, CURATED, RESULTADOS, ahora_utc, guardar_json  # noqa: E402

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow.dataset as ds  # noqa: E402


def fases(oni):
    s = np.where(oni >= 0.5, 1, np.where(oni <= -0.5, -1, 0))
    s = pd.Series(s, index=oni.index)
    grp = (s != s.shift()).cumsum()
    largo = s.groupby(grp).transform("size")
    return pd.Series(np.where((s == 1) & (largo >= 5), "El Nino",
                              np.where((s == -1) & (largo >= 5), "La Nina", "Neutral")), index=oni.index), grp


def main():
    out = {"generado_utc": ahora_utc()}

    # --- TAO
    t = pd.read_parquet(os.path.join(CURATED, "tao"),
                        columns=["boya_id", "sst", "temp_aire", "viento_zonal", "humedad", "en_posicion_nominal"])
    out["tao"] = {
        "filas": int(len(t)), "boyas": int(t.boya_id.nunique()),
        "correlaciones_sst": {v: {"r": round(float(t[["sst", v]].dropna().corr().iloc[0, 1]), 4),
                                  "n": int(len(t[["sst", v]].dropna()))}
                              for v in ("temp_aire", "viento_zonal", "humedad")},
    }

    # --- ONI
    e = pd.read_parquet(os.path.join(AGG, "enso_nino34")).sort_values("fecha").reset_index(drop=True)
    e = e[e["oni"].notna()].reset_index(drop=True)
    fase, grp = fases(e["oni"])
    e["grp"] = grp.values
    nino = e[fase == "El Nino"]
    picos = (nino.loc[nino.groupby("grp")["oni"].idxmax(), ["fecha", "oni"]]
             .sort_values("oni", ascending=False).head(5))
    nina = e[fase == "La Nina"]
    valles = (nina.loc[nina.groupby("grp")["oni"].idxmin(), ["fecha", "oni"]]
              .sort_values("oni").head(3))
    out["oni"] = {
        "meses_con_oni": int(len(e)), "desde": e.fecha.min().strftime("%Y-%m"), "hasta": e.fecha.max().strftime("%Y-%m"),
        "por_fase": {k: int(v) for k, v in fase.value_counts().items()},
        "eventos_el_nino": int(nino.grp.nunique()), "eventos_la_nina": int(nina.grp.nunique()),
        "picos_el_nino": [{"mes": r.fecha.strftime("%Y-%m"), "oni": float(r.oni)} for r in picos.itertuples()],
        "valles_la_nina": [{"mes": r.fecha.strftime("%Y-%m"), "oni": float(r.oni)} for r in valles.itertuples()],
    }
    # Climatologia fija 1991-2020 sobre el mismo indice Nino 3.4 mensual
    full = pd.read_parquet(os.path.join(AGG, "enso_nino34")).sort_values("fecha").reset_index(drop=True)
    clim = full[full.anio.between(1991, 2020)].groupby("mes")["nino34_sst"].mean()
    full["anom_fija"] = full["nino34_sst"] - full["mes"].map(clim)
    full["oni_fija"] = full["anom_fija"].rolling(3, center=True, min_periods=3).mean().round(2)
    ff = full[full["oni_fija"].notna()].reset_index(drop=True)
    fase_fija, _ = fases(ff["oni_fija"])
    antes = ff.anio < 2000
    out["climatologia"] = {
        "movil_cpc": out["oni"]["por_fase"],
        "fija_1991_2020": {k: int(v) for k, v in fase_fija.value_counts().items()},
        "fija_1980_1999": {k: int(v) for k, v in fase_fija[antes].value_counts().items()},
        "movil_1980_1999": {k: int(v) for k, v in fase[e.fecha.dt.year < 2000].value_counts().items()},
    }

    # --- Kaggle Sudamerica y Brasil
    d = ds.dataset(os.path.join(CURATED, "ersst"), format="parquet", partitioning="hive")
    sa = d.to_table(columns=["fecha", "lat", "lon", "sst", "decada"],
                    filter=ds.field("fuente") == "ersst_kaggle_south_america").to_pandas()
    br = d.to_table(columns=["fecha", "lat", "lon", "sst"],
                    filter=ds.field("fuente") == "ersst_kaggle_brazil").to_pandas()
    sa["celda"] = sa.lat.astype(str) + "_" + sa.lon.astype(str)
    dec = sa.groupby("decada")["sst"].mean().round(3)
    m = br.merge(sa[["fecha", "lat", "lon", "sst"]], on=["fecha", "lat", "lon"], how="left", suffixes=("_br", "_sa"))
    out["kaggle"] = {
        "sudamerica": {"filas": int(len(sa)), "celdas": int(sa.celda.nunique()),
                       "desde": sa.fecha.min().strftime("%Y-%m"), "hasta": sa.fecha.max().strftime("%Y-%m"),
                       "sst_media_por_decada": {str(int(k)): float(v) for k, v in dec.items()}},
        "brasil": {"filas": int(len(br)), "sin_par_en_sudamerica": int(m.sst_sa.isna().sum()),
                   "dif_abs_max_vs_sudamerica": float((m.sst_br - m.sst_sa).abs().max()),
                   "desde": br.fecha.min().strftime("%Y-%m"), "hasta": br.fecha.max().strftime("%Y-%m")},
    }
    guardar_json(out, os.path.join(RESULTADOS, "metricas_presentacion.json"))
    import json
    print(json.dumps(out, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
