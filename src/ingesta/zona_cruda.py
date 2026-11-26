"""
Fase 3 - Tareas 1 y 2: Zona cruda inmutable + manifiesto `lotes_ingesta` + verificacion de volumen.

- Copia byte a byte data/landing/<zona>/* -> data/raw/<zona>/* (sin modificar).
- Calcula SHA-256 en origen y destino; si difieren, aborta. Si un archivo ya existe
  en raw/ con otro hash, aborta (la zona cruda es inmutable: no se sobrescribe).
- Mide tamano real (bytes del sistema de archivos), filas reales (CSV, lector csv)
  y celdas oceanicas reales (NetCDF, descartando _FillValue / continente).
- Marca los archivos de raw/ como solo lectura.
- Escribe data/raw/_manifiesto_lotes_ingesta.json y reports/results/volumen.json.
"""
import csv
import math
import os
import shutil
import stat
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import (LANDING, MANIFIESTO, RAW, RESULTADOS, SUBIDOS, ZONAS, ahora_utc,  # noqa: E402
                   cargar_json, guardar_json, lote_id, sha256_archivo)

MIN_MB, MAX_MB = 100, 500
# Descripcion de los CSV subidos manualmente (clasificados por nombre de archivo)
CSV_SUBIDOS = {
    "elnino.csv": ("tao", "Boyas TAO/TRITON (NOAA PMEL) - El Nino Data Set, 1980-1998"),
    "ersst_brazil.csv": ("ersst_kaggle", "NOAA ERSST v5 - extracto regional Brasil (Kaggle)"),
    "ersst_south_america.csv": ("ersst_kaggle", "NOAA ERSST v5 - extracto regional Sudamerica (Kaggle)"),
}
NCEI_BASE = "https://www.ncei.noaa.gov/pub/data/cmb/ersst/v5/netcdf/"


def contar_csv(ruta):
    """Cuenta registros reales con el lector CSV (respeta comillas) y filas con SST valida."""
    total, con_sst = 0, 0
    with open(ruta, newline="", encoding="utf-8", errors="replace") as f:
        r = csv.reader(f)
        cab = [c.strip().lower() for c in next(r)]
        idx = None
        for nombre in ("sst", "sea surface temp"):
            if nombre in cab:
                idx = cab.index(nombre)
        for fila in r:
            if not fila:
                continue
            total += 1
            if idx is not None and idx < len(fila):
                try:
                    v = float(fila[idx])
                    if not math.isnan(v) and -900 < v < 900:
                        con_sst += 1
                except ValueError:
                    pass
    return {"columnas": cab, "filas": total, "filas_con_sst_valida": con_sst}


def contar_netcdf(ruta):
    import netCDF4
    import numpy as np
    with netCDF4.Dataset(ruta) as ds:
        v = ds.variables["sst"]
        datos = v[:]  # MaskedArray: _FillValue -> mascara
        total = int(datos.size)
        mascara = np.ma.getmaskarray(datos) | ~np.isfinite(np.ma.getdata(datos))
        oceano = int(total - mascara.sum())
        return {"celdas_totales": total, "celdas_oceanicas": oceano,
                "celdas_relleno": total - oceano,
                "fill_value": float(getattr(v, "_FillValue", float("nan"))),
                "dims": {d: len(ds.dimensions[d]) for d in v.dimensions}}


def solo_lectura(ruta):
    os.chmod(ruta, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)


def main():
    log_ersst = {}
    log_path = os.path.join(LANDING, "ersst_global", "_descarga_log.json")
    if os.path.exists(log_path):
        log_ersst = {r["archivo"]: r for r in cargar_json(log_path)["archivos"]}

    lotes, errores = [], []
    # Origen por zona: CSV desde datasets_subidos/ (carga manual), NetCDF desde data/landing/
    subidos = sorted(n for n in os.listdir(SUBIDOS) if n.lower().endswith(".csv")) if os.path.isdir(SUBIDOS) else []
    desconocidos = [n for n in subidos if n.lower() not in CSV_SUBIDOS]
    if desconocidos:
        print(f"AVISO: CSV no reconocidos en datasets_subidos/ (se ignoran): {desconocidos}")
    faltan = [n for n in CSV_SUBIDOS if n not in {x.lower() for x in subidos}]
    if faltan:
        print(f"AVISO: faltan en datasets_subidos/: {faltan}")
    for zona, sub in ZONAS.items():
        destino_dir = os.path.join(RAW, sub)
        os.makedirs(destino_dir, exist_ok=True)
        if zona == "ersst_global":
            origen_dir = os.path.join(LANDING, sub)
            nombres = sorted(n for n in os.listdir(origen_dir) if n.endswith(".nc")) if os.path.isdir(origen_dir) else []
        else:
            origen_dir = SUBIDOS
            nombres = [n for n in subidos if CSV_SUBIDOS.get(n.lower(), ("",))[0] == zona]
        print(f"[{zona}] {len(nombres)} archivos")
        for i, n in enumerate(nombres, 1):
            src, dst = os.path.join(origen_dir, n), os.path.join(destino_dir, n)
            sha_src = sha256_archivo(src)
            if os.path.exists(dst):
                sha_dst = sha256_archivo(dst)
                if sha_dst != sha_src:
                    errores.append(f"{dst}: ya existe con otro SHA-256 (zona cruda inmutable)")
                    continue
            else:
                shutil.copy2(src, dst)
                sha_dst = sha256_archivo(dst)
                if sha_dst != sha_src:
                    errores.append(f"{dst}: SHA-256 difiere tras la copia")
                    continue
            solo_lectura(dst)

            reg = {
                "lote_id": lote_id(zona, n),
                "archivo": n,
                "zona": zona,
                "ruta_raw": os.path.relpath(dst, RAW).replace("\\", "/"),
                "sha256": sha_src,
                "tamano_bytes": os.path.getsize(dst),
                "fecha_registro_utc": ahora_utc(),
            }
            if n.lower().endswith(".nc"):
                d = log_ersst.get(n, {})
                reg["fuente"] = "NOAA NCEI ERSST v5 (global, mensual, 2x2 grados)"
                reg["url"] = d.get("url", NCEI_BASE + n)
                reg["fecha_descarga_utc"] = d.get("fecha_descarga_utc")
                reg["last_modified_servidor"] = d.get("last_modified_servidor")
                reg["periodo"] = n[9:15]
                reg["conteo"] = contar_netcdf(dst)
            else:
                reg["fuente"] = CSV_SUBIDOS[n.lower()][1]
                reg["origen_carga"] = "archivo subido manualmente por el usuario (datasets_subidos/)"
                # Fecha de llegada del archivo al proyecto (mtime del archivo subido, UTC)
                reg["fecha_descarga_utc"] = datetime.fromtimestamp(os.path.getmtime(src), timezone.utc).isoformat()
                reg["conteo"] = contar_csv(dst)
            lotes.append(reg)
            if i % 250 == 0:
                print(f"  {i}/{len(nombres)}")

    if errores:
        print("ERRORES:\n  " + "\n  ".join(errores))
        sys.exit(1)

    guardar_json({"generado_utc": ahora_utc(), "lotes": lotes}, MANIFIESTO)

    # ---------------- Verificacion de volumen ----------------
    por_zona = {}
    for r in lotes:
        z = por_zona.setdefault(r["zona"], {"archivos": 0, "bytes": 0, "filas_o_celdas": 0,
                                            "celdas_relleno_descartadas": 0})
        z["archivos"] += 1
        z["bytes"] += r["tamano_bytes"]
        c = r["conteo"]
        z["filas_o_celdas"] += c.get("celdas_oceanicas", c.get("filas", 0))
        z["celdas_relleno_descartadas"] += c.get("celdas_relleno", 0)
    total = sum(z["bytes"] for z in por_zona.values())
    for z in por_zona.values():
        z["MB"] = round(z["bytes"] / 1e6, 3)
        z["MiB"] = round(z["bytes"] / 2**20, 3)
    mb = total / 1e6
    vol = {
        "metodologia": ("Suma de os.path.getsize() de cada archivo copiado a data/raw/ "
                        "(bytes reales en disco del contenido, verificado por SHA-256 igual al origen). "
                        "MB = 10^6 bytes (SI); MiB = 2^20 bytes se reporta como referencia. "
                        "Filas CSV contadas con csv.reader (sin encabezado); celdas oceanicas NetCDF = "
                        "celdas de la variable sst sin _FillValue (mascara netCDF4)."),
        "por_zona": por_zona,
        "total_archivos": len(lotes),
        "total_bytes": total,
        "total_MB": round(mb, 3),
        "total_MiB": round(total / 2**20, 3),
        "rango_requerido_MB": [MIN_MB, MAX_MB],
        "cumple_requisito": MIN_MB <= mb <= MAX_MB,
        "medido_utc": ahora_utc(),
    }
    if not vol["cumple_requisito"]:
        vol["propuesta_ajuste"] = (
            "Por debajo del minimo: incorporar observaciones TAO adicionales desde el portal "
            "PMEL (https://www.pmel.noaa.gov/tao/drupal/disdel/) o ampliar variables ERSST (ssta). "
            if mb < MIN_MB else
            "Por encima del maximo: restringir el rango temporal de ERSST global (p.ej. 1950-presente).")
    guardar_json(vol, os.path.join(RESULTADOS, "volumen.json"))
    print(f"TOTAL: {len(lotes)} archivos, {total} bytes = {mb:.3f} MB "
          f"({total / 2**20:.3f} MiB) -> cumple 100-500 MB: {vol['cumple_requisito']}")
    for k, z in por_zona.items():
        print(f"  {k}: {z['archivos']} arch, {z['MB']} MB, filas/celdas={z['filas_o_celdas']}")


if __name__ == "__main__":
    main()
