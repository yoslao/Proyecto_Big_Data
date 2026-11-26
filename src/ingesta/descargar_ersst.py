"""
Fase 3 - Tarea 1: Ingesta de la serie global NOAA ERSST v5 (NetCDF mensual).

Descarga todos los archivos ersst.v5.YYYYMM.nc listados en el repositorio
oficial de NOAA NCEI, con reintentos y backoff exponencial. Solo usa la
libreria estandar de Python para poder ejecutarse en cualquier host.

Registra, por archivo, la URL de origen y la fecha/hora UTC de descarga en
un log JSON que luego consume el manifiesto `lotes_ingesta`.

Uso:
    python src/ingesta/descargar_ersst.py [--destino data/landing/ersst_global]
                                          [--hilos 8] [--desde 185401] [--hasta 999912]
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

BASE_URL = "https://www.ncei.noaa.gov/pub/data/cmb/ersst/v5/netcdf/"
PATRON = re.compile(r'href="(ersst\.v5\.(\d{6})\.nc)"')
UA = "Mozilla/5.0 (compatible; academic-bigdata-pipeline/1.0)"


def http_get(url, intentos=6, timeout=60):
    espera = 2
    for i in range(1, intentos + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read(), dict(r.headers)
        except Exception as e:  # noqa: BLE001
            if i == intentos:
                raise
            print(f"  reintento {i}/{intentos} {url}: {e}", file=sys.stderr)
            time.sleep(espera)
            espera = min(espera * 2, 60)


def listar_archivos():
    html, _ = http_get(BASE_URL)
    nombres = sorted({m.group(1) for m in PATRON.finditer(html.decode("utf-8", "replace"))})
    return nombres


def descargar(nombre, destino):
    ruta = os.path.join(destino, nombre)
    url = BASE_URL + nombre
    if os.path.exists(ruta) and os.path.getsize(ruta) > 0:
        return {"archivo": nombre, "url": url, "estado": "existente",
                "fecha_descarga_utc": datetime.fromtimestamp(os.path.getmtime(ruta), timezone.utc).isoformat()}
    datos, headers = http_get(url)
    largo = headers.get("Content-Length")
    if largo is not None and int(largo) != len(datos):
        raise IOError(f"{nombre}: tamano {len(datos)} != Content-Length {largo}")
    tmp = ruta + ".part"
    with open(tmp, "wb") as f:
        f.write(datos)
    os.replace(tmp, ruta)
    return {"archivo": nombre, "url": url, "estado": "descargado", "bytes": len(datos),
            "last_modified_servidor": headers.get("Last-Modified"),
            "fecha_descarga_utc": datetime.now(timezone.utc).isoformat()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--destino", default="data/landing/ersst_global")
    ap.add_argument("--hilos", type=int, default=8)
    ap.add_argument("--desde", default="198001")
    ap.add_argument("--hasta", default="999912")
    a = ap.parse_args()
    os.makedirs(a.destino, exist_ok=True)

    nombres = [n for n in listar_archivos() if a.desde <= n[9:15] <= a.hasta]
    print(f"Archivos listados en NCEI dentro del rango: {len(nombres)} ({nombres[0]} .. {nombres[-1]})")

    log_path = os.path.join(a.destino, "_descarga_log.json")
    previo = {}
    if os.path.exists(log_path):
        with open(log_path, encoding="utf-8") as f:
            previo = {r["archivo"]: r for r in json.load(f)["archivos"]}

    resultados, errores = [], []
    with ThreadPoolExecutor(max_workers=a.hilos) as ex:
        futs = {ex.submit(descargar, n, a.destino): n for n in nombres}
        for i, fu in enumerate(as_completed(futs), 1):
            n = futs[fu]
            try:
                r = fu.result()
                if r["estado"] == "existente" and n in previo:
                    r = previo[n]  # conservar la fecha de descarga original
                resultados.append(r)
            except Exception as e:  # noqa: BLE001
                errores.append({"archivo": n, "error": str(e)})
            if i % 200 == 0:
                print(f"  {i}/{len(nombres)}")

    resultados.sort(key=lambda r: r["archivo"])
    with open(log_path, "w", encoding="utf-8") as f:
        json.dump({"fuente": BASE_URL, "total_listados": len(nombres),
                   "archivos": resultados, "errores": errores}, f, indent=1)
    print(f"OK: {len(resultados)}  errores: {len(errores)}  log: {log_path}")
    sys.exit(1 if errores else 0)


if __name__ == "__main__":
    main()
