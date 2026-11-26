"""Configuracion compartida del pipeline ENSO (Fase 3)."""
import hashlib
import json
import os
from datetime import datetime, timezone

RAIZ = os.environ.get("PROYECTO", "/proyecto")
DATA = os.path.join(RAIZ, "data")
LANDING = os.path.join(DATA, "landing")          # descargas automaticas (NetCDF NCEI)
SUBIDOS = os.path.join(RAIZ, "datasets_subidos")  # CSV subidos manualmente por el usuario
RAW = os.path.join(DATA, "raw")
CURATED = os.path.join(DATA, "curated")
AGG = os.path.join(DATA, "aggregated")
REPORTES = os.path.join(RAIZ, "reports")
RESULTADOS = os.path.join(REPORTES, "results")
FIGURAS = os.path.join(REPORTES, "figures")
MANIFIESTO = os.path.join(RAW, "_manifiesto_lotes_ingesta.json")

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017/?replicaSet=rs0")
MONGO_DB = os.environ.get("MONGO_DB", "enso")

# Subcarpetas de la zona cruda (Tarea 2)
ZONAS = {"tao": "tao", "ersst_kaggle": "ersst_kaggle", "ersst_global": "ersst_global"}

# Rangos fisicos validos (intervalo abierto, Tabla 15 - E4 calidad)
RANGOS = {
    "viento_zonal": (-50.0, 50.0),
    "viento_meridional": (-50.0, 50.0),
    "humedad": (0.0, 100.0),
    "temp_aire": (-10.0, 45.0),
    "sst": (-2.0, 40.0),
}

# Region Nino 3.4: 5N-5S, 170W-120W
NINO34 = {"lat_min": -5.0, "lat_max": 5.0, "lon_min": -170.0, "lon_max": -120.0}
# Periodo base de la climatologia para anomalias (estilo CPC, ultimo periodo de 30 anios)
CLIMA_BASE = (1991, 2020)


def sha256_archivo(ruta, bloque=1 << 20):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for b in iter(lambda: f.read(bloque), b""):
            h.update(b)
    return h.hexdigest()


def lote_id(zona, nombre):
    """Identificador deterministico del lote de carga.

    - TAO y Kaggle: un lote por archivo  -> "<zona>:<archivo sin extension>"
    - ERSST global: un lote por anio      -> "ersst_global:<YYYY>" (12 NetCDF mensuales)
      (agrupar por anio evita 1 bucket por medicion en la coleccion time-series sst_ersst)
    El id no incluye el hash: reingestar una version corregida del archivo reemplaza
    (borra por meta.lote_id e inserta) en lugar de duplicar. El SHA-256 va en el manifiesto.
    """
    base = os.path.splitext(nombre)[0]
    if zona == "ersst_global":
        return f"ersst_global:{base[9:13]}"
    return f"{zona}:{base}"


def ahora_utc():
    return datetime.now(timezone.utc).isoformat()


def guardar_json(obj, ruta):
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False, default=str)


def cargar_json(ruta):
    with open(ruta, encoding="utf-8") as f:
        return json.load(f)


def spark_session(app):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app)
            .master(os.environ.get("SPARK_MASTER", "local[*]"))
            .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "3g"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "48")
            # static: cada ejecucion reemplaza por completo la zona curada (evita particiones huerfanas)
            .config("spark.sql.sources.partitionOverwriteMode", "static")
            .config("spark.sql.parquet.compression.codec", "snappy")
            # ERSST empieza en 1854: fechas < 1900 requieren TIMESTAMP_MICROS (ISO) y calendario
            # gregoriano proleptico; INT96 legacy no las representa sin ambiguedad.
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
            .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
            .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
            .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())
