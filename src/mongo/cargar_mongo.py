"""
Fase 3 - Tarea 5 / Etapa E9: Carga a MongoDB (modelo documental de la Seccion VII).

Colecciones:
  lotes_ingesta    (normal)       manifiesto de procedencia (1 doc por lote)
  obs_tao          (time-series)  timeField=fecha, metaField=meta{lote_id,fuente,boya_id}
  sst_ersst        (time-series)  timeField=fecha, metaField=meta{lote_id,fuente,celda_id}
  enso_nino34      (normal)       serie mensual Nino 3.4 / ONI / fase (Trabajo 3)
  agg_tao_mensual  (normal)       Trabajo 1
  agg_ersst_fase   (normal)       Trabajo 2

Politica CAP/PACELC (Seccion VI): durante la carga se prioriza CONSISTENCIA
(writeConcern w:"majority", j:true; readConcern "majority"). Las consultas historicas
(src/mongo/consultas.js) leen con readPreference "secondaryPreferred" (DISPONIBILIDAD).

Idempotencia: para cada lote a cargar -> delete_many({"meta.lote_id": L}) y luego insert.
Reprocesar el mismo lote deja exactamente el mismo estado.

NO se imputan ausentes: los campos nulos se OMITEN del documento y su nombre ya viene
en el arreglo `faltantes` desde la zona curada.

Uso: python src/mongo/cargar_mongo.py [--colecciones obs_tao,sst_ersst,...] [--lotes L1,L2]
"""
import argparse
import hashlib
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import (AGG, CURATED, MANIFIESTO, MONGO_DB, MONGO_URI, RESULTADOS,  # noqa: E402
                   ahora_utc, cargar_json, guardar_json, spark_session)

from pyspark.sql import functions as F  # noqa: E402

LOTE_DERIVADO = {"enso_nino34": "derivado:trabajo3_enso_nino34",
                 "agg_tao_mensual": "derivado:trabajo1_agg_tao_mensual",
                 "agg_ersst_fase": "derivado:trabajo2_agg_ersst_fase"}
TODAS = ["lotes_ingesta", "obs_tao", "sst_ersst", "enso_nino34", "agg_tao_mensual", "agg_ersst_fase"]
VARS_TAO = ["viento_zonal", "viento_meridional", "humedad", "temp_aire", "sst"]


def cliente():
    from pymongo import MongoClient
    from pymongo.read_concern import ReadConcern
    from pymongo.write_concern import WriteConcern
    c = MongoClient(MONGO_URI, tz_aware=True, w="majority", journal=True, readConcernLevel="majority",
                    retryWrites=True)
    db = c.get_database(MONGO_DB, write_concern=WriteConcern(w="majority", j=True),
                        read_concern=ReadConcern("majority"))
    return c, db


# --------------------------------------------------------------------------- esquema
def num():
    return {"bsonType": ["double", "int", "long", "decimal"]}


PUNTO = {"bsonType": "object", "required": ["type", "coordinates"], "properties": {
    "type": {"enum": ["Point"]},
    "coordinates": {"bsonType": "array", "minItems": 2, "maxItems": 2,
                    "items": {"bsonType": ["double", "int"]}}}}
META = lambda extra: {"bsonType": "object", "required": ["lote_id", "fuente"] + extra,  # noqa: E731
                      "properties": {"lote_id": {"bsonType": "string"}, "fuente": {"bsonType": "string"}}}
FALT = {"bsonType": "array", "items": {"bsonType": "string"}}

VALIDADORES = {
    "lotes_ingesta": {"bsonType": "object",
                      "required": ["_id", "zona", "fuente", "archivos", "tamano_bytes", "fecha_descarga", "estado"],
                      "properties": {"tamano_bytes": {"bsonType": ["int", "long"]},
                                     "fecha_descarga": {"bsonType": "date"},
                                     "archivos": {"bsonType": "array", "minItems": 1}}},
    "obs_tao": {"bsonType": "object", "required": ["fecha", "meta", "obs_id", "ubicacion", "faltantes", "origen"],
                "properties": {"fecha": {"bsonType": "date"}, "meta": META(["boya_id"]), "ubicacion": PUNTO,
                               "faltantes": FALT, **{v: num() for v in VARS_TAO},
                               "humedad": {"bsonType": ["double", "int"], "minimum": 0, "maximum": 100}}},
    "sst_ersst": {"bsonType": "object", "required": ["fecha", "meta", "obs_id", "ubicacion", "sst", "origen"],
                  "properties": {"fecha": {"bsonType": "date"}, "meta": META(["celda_id"]), "ubicacion": PUNTO,
                                 "sst": {"bsonType": ["double", "int"], "minimum": -2, "maximum": 40},
                                 "faltantes": FALT}},
    "enso_nino34": {"bsonType": "object", "required": ["_id", "fecha", "nino34_sst", "fase", "meta"],
                    "properties": {"fecha": {"bsonType": "date"},
                                   "fase": {"enum": ["El Nino", "La Nina", "Neutral"]}, "meta": META([])}},
    "agg_tao_mensual": {"bsonType": "object", "required": ["_id", "boya_id", "fecha", "variables", "meta"],
                        "properties": {"fecha": {"bsonType": "date"}, "ubicacion": PUNTO, "meta": META([])}},
    "agg_ersst_fase": {"bsonType": "object", "required": ["_id", "celda_id", "fase", "periodo", "sst", "meta"],
                       "properties": {"ubicacion": PUNTO, "fase": {"enum": ["El Nino", "La Nina", "Neutral"]},
                                      "meta": META([])}},
}
TS = {
    "obs_tao": {"timeField": "fecha", "metaField": "meta", "granularity": "hours"},
    # Datos mensuales: buckets de hasta 1 anio (MongoDB >= 6.3)
    "sst_ersst": {"timeField": "fecha", "metaField": "meta",
                  "bucketMaxSpanSeconds": 31536000, "bucketRoundingSeconds": 31536000},
}
INDICES = {
    "lotes_ingesta": [[("zona", 1)]],
    "obs_tao": [[("meta.boya_id", 1), ("fecha", 1)], [("meta.lote_id", 1)], [("ubicacion", "2dsphere")],
                [("obs_id", 1)]],
    "sst_ersst": [[("meta.celda_id", 1), ("fecha", 1)], [("meta.lote_id", 1)], [("ubicacion", "2dsphere")],
                  [("meta.lote_id", 1), ("obs_id", 1)],
                  [("meta.fuente", 1), ("fecha", 1)]],
    "enso_nino34": [[("fecha", 1)], [("fase", 1), ("decada", 1)]],
    "agg_tao_mensual": [[("boya_id", 1), ("fecha", 1)], [("fase", 1)], [("ubicacion", "2dsphere")]],
    "agg_ersst_fase": [[("celda_id", 1), ("fase", 1), ("periodo", 1)], [("ubicacion", "2dsphere")]],
}


def crear_esquema(db):
    # MongoDB 7.0 no admite `validator` en colecciones time-series (error 72 InvalidOptions):
    # para obs_tao y sst_ersst el mismo $jsonSchema se verifica como consulta en el control
    # de calidad C3 (src/quality/controles.py), contando documentos que lo violan.
    existentes = set(db.list_collection_names())
    for nombre in TODAS:
        if nombre in TS:
            if nombre not in existentes:
                db.create_collection(nombre, timeseries=TS[nombre])
        elif nombre not in existentes:
            db.create_collection(nombre, validator={"$jsonSchema": VALIDADORES[nombre]},
                                 validationLevel="strict", validationAction="error")
        else:
            db.command("collMod", nombre, validator={"$jsonSchema": VALIDADORES[nombre]})
        for idx in INDICES[nombre]:
            db[nombre].create_index(idx)


# --------------------------------------------------------------------------- documentos
def limpio(d):
    """Omite claves con None (no imputacion). Recursivo para subdocumentos."""
    out = {}
    for k, v in d.items():
        if isinstance(v, dict):
            v = limpio(v)
            if not v:
                continue
        if v is None:
            continue
        out[k] = v
    return out


def utc(dt):
    return dt.replace(tzinfo=timezone.utc) if dt is not None and dt.tzinfo is None else dt


def doc_tao(r):
    d = {"fecha": utc(r["fecha"]),
         "meta": {"lote_id": r["lote_id"], "fuente": "tao", "boya_id": r["boya_id"]},
         "obs_id": r["obs_id"],
         "ubicacion": {"type": "Point", "coordinates": [float(r["lon"]), float(r["lat"])]},
         "celda_ersst": r["celda_ersst"], "en_nino34": r["en_nino34"],
         "posicion_nominal": {"lat": r.get("lat_nominal"), "lon": r.get("lon_nominal"),
                              "dist_lat": r.get("dist_nominal_lat"), "dist_lon": r.get("dist_nominal_lon"),
                              "en_posicion": r.get("en_posicion_nominal")},
         **{v: r[v] for v in VARS_TAO},
         "faltantes": list(r["faltantes"]),
         "fuera_rango": list(r["fuera_rango"]) or None,
         "origen": {"archivo": r["archivo"], "fila": r["origen_fila"], "fecha_original": r["origen_fecha"]}}
    return limpio(d)


def doc_ersst(r):
    d = {"fecha": utc(r["fecha"]),
         "meta": {"lote_id": r["lote_id"], "fuente": r["fuente"], "celda_id": r["celda_id"]},
         "obs_id": r["obs_id"],
         "ubicacion": {"type": "Point", "coordinates": [float(r["lon"]), float(r["lat"])]},
         "en_nino34": r["en_nino34"], "sst": r["sst"], "anomalia": r["anomalia"], "ssta_noaa": r["ssta_noaa"],
         "faltantes": list(r["faltantes"]),
         "fuera_rango": list(r["fuera_rango"]) or None,
         "origen": {"archivo": r["archivo"], "lon_original": r["lon_original"]}}
    return limpio(d)


def doc_enso(r):
    return limpio({"_id": r["fecha"].strftime("%Y-%m"), "fecha": utc(r["fecha"]), "anio": r["anio"], "mes": r["mes"],
                   "decada": r["decada"], "temporada": r["temporada"], "nino34_sst": r["nino34_sst"],
                   "clim_base": r["clim_base"], "periodo_base": f"{r['base_ini']}-{r['base_fin']}",
                   "anomalia": r["anomalia"], "oni": r["oni"], "fase": r["fase"], "fase_umbral": r["fase_umbral"],
                   "celdas": r["celdas"],
                   "meta": {"lote_id": LOTE_DERIVADO["enso_nino34"], "fuente": "derivado",
                            "origen": {"coleccion": "sst_ersst", "fuente": "ersst_global", "trabajo": "T3"}}})


def doc_agg_tao(r):
    variables = {}
    for v in VARS_TAO:
        variables[v] = limpio({k: r[f"{v}_{k}"] for k in ("n", "prom", "desv", "min", "max")}) or None
    return limpio({"_id": f"{r['boya_id']}|{r['anio']:04d}-{r['mes']:02d}", "boya_id": r["boya_id"],
                   "fecha": utc(r["fecha"]), "anio": r["anio"], "mes": r["mes"], "decada": r["decada"],
                   "ubicacion": {"type": "Point", "coordinates": [float(r["lon"]), float(r["lat"])]},
                   "celda_ersst": r["celda_ersst"], "n_obs": r["n_obs"], "fase": r["fase"], "oni": r["oni"], "variables": variables,
                   "faltantes": [v for v in VARS_TAO if variables[v] is None],
                   "meta": {"lote_id": LOTE_DERIVADO["agg_tao_mensual"], "fuente": "derivado",
                            "origen": {"coleccion": "obs_tao", "trabajo": "T1"}}})


def doc_agg_ersst(r):
    return limpio({"_id": f"{r['celda_id']}|{r['fase']}|{r['periodo']}", "celda_id": r["celda_id"], "fase": r["fase"],
                   "periodo": r["periodo"], "decada": r["decada"],
                   "ubicacion": {"type": "Point", "coordinates": [float(r["lon"]), float(r["lat"])]},
                   "n_meses": r["n_meses"],
                   "sst": {"prom": r["sst_prom"], "desv": r["sst_desv"], "min": r["sst_min"], "max": r["sst_max"]},
                   "anomalia": {"prom": r["anom_prom"], "n": r["anom_n"]}, "ssta_noaa_prom": r["ssta_noaa_prom"],
                   "meta": {"lote_id": LOTE_DERIVADO["agg_ersst_fase"], "fuente": "derivado",
                            "origen": {"coleccion": "sst_ersst", "fuente": "ersst_global", "trabajo": "T2"}}})


def insertar_exactamente_una_vez(db, coleccion, buf, intentos=10):
    """Inserta un lote de documentos tolerando failover del replica set sin duplicar.

    Ante un error transitorio (cambio de PRIMARY, write concern majority no confirmado,
    timeout de red) parte del lote pudo haberse escrito. Antes de reintentar se borran los
    documentos de ESE lote (por meta.lote_id + obs_id / _id) y se vuelve a insertar completo:
    el resultado final es exactamente una copia de cada documento.
    """
    import time
    from pymongo.errors import AutoReconnect, BulkWriteError, ConnectionFailure, OperationFailure
    espera = 2
    for i in range(1, intentos + 1):
        try:
            db[coleccion].insert_many(buf, ordered=False)
            return
        except (AutoReconnect, ConnectionFailure, BulkWriteError, OperationFailure) as e:
            if isinstance(e, BulkWriteError) and e.details.get("writeErrors"):
                raise  # error de datos (no transitorio): no se reintenta
            if i == intentos:
                raise
            time.sleep(espera)
            espera = min(espera * 2, 60)
            if "obs_id" in buf[0]:
                por_lote = {}
                for d in buf:
                    por_lote.setdefault(d["meta"]["lote_id"], []).append(d["obs_id"])
                for lid, ids in por_lote.items():
                    db[coleccion].delete_many({"meta.lote_id": lid, "obs_id": {"$in": ids}})
            else:
                db[coleccion].delete_many({"_id": {"$in": [d["_id"] for d in buf]}})


def escribir_particion(coleccion, constructor, lote=5000):
    def _f(filas):
        c, db = cliente()
        buf = []
        for r in filas:
            buf.append(constructor(r.asDict()))
            if len(buf) >= lote:
                insertar_exactamente_una_vez(db, coleccion, buf)
                buf = []
        if buf:
            insertar_exactamente_una_vez(db, coleccion, buf)
        c.close()
    return _f


# --------------------------------------------------------------------------- lotes
def construir_lotes():
    porlote = {}
    for r in cargar_json(MANIFIESTO)["lotes"]:
        porlote.setdefault(r["lote_id"], []).append(r)
    docs = []
    for lid, arch in sorted(porlote.items()):
        arch.sort(key=lambda x: x["archivo"])
        fechas = [x["fecha_descarga_utc"] for x in arch if x.get("fecha_descarga_utc")]
        sha_lote = hashlib.sha256("".join(x["sha256"] for x in arch).encode()).hexdigest()
        docs.append(limpio({
            "_id": lid, "zona": arch[0]["zona"], "fuente": arch[0].get("fuente") or arch[0]["zona"],
            "url": arch[0].get("url") if len(arch) == 1 else None,
            "origen_carga": arch[0].get("origen_carga") or "descarga automatica NOAA NCEI",
            "n_archivos": len(arch),
            "tamano_bytes": sum(x["tamano_bytes"] for x in arch),
            "sha256": arch[0]["sha256"] if len(arch) == 1 else None,
            "sha256_lote": sha_lote,
            "fecha_descarga": datetime.fromisoformat(max(fechas)) if fechas else None,
            "archivos": [limpio({"archivo": x["archivo"], "sha256": x["sha256"], "tamano_bytes": x["tamano_bytes"],
                                 "url": x.get("url"), "fecha_descarga": datetime.fromisoformat(x["fecha_descarga_utc"])
                                 if x.get("fecha_descarga_utc") else None,
                                 "ruta_raw": x["ruta_raw"],
                                 "filas_fuente": x["conteo"].get("filas"),
                                 "celdas_oceanicas": x["conteo"].get("celdas_oceanicas"),
                                 "celdas_relleno": x["conteo"].get("celdas_relleno")}) for x in arch],
            "estado": "registrado"}))
    for lid, nombre in LOTE_DERIVADO.items():
        docs.append({"_id": nombre, "zona": "derivado", "fuente": f"pipeline Spark ({lid})", "n_archivos": 1,
                     "tamano_bytes": 0, "fecha_descarga": datetime.now(timezone.utc),
                     "archivos": [{"archivo": f"data/aggregated/{lid}"}], "estado": "registrado"})
    return docs


# --------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--colecciones", default=",".join(TODAS))
    ap.add_argument("--lotes", default="", help="lista de lote_id a reprocesar (vacio = todos)")
    ap.add_argument("--particiones", type=int, default=6)
    ap.add_argument("--registro", default="colecciones",
                    help="clave del JSON de resultados (p.ej. idempotencia para la prueba de reproceso)")
    a = ap.parse_args()
    cols = a.colecciones.split(",")
    filtro_lotes = [x for x in a.lotes.split(",") if x]

    c, db = cliente()
    crear_esquema(db)
    rep = {"inicio_utc": ahora_utc(), "write_concern": "majority (j:true)", "read_concern": "majority",
           "colecciones": {}}

    lotes = construir_lotes()
    for d in lotes:
        if not filtro_lotes or d["_id"] in filtro_lotes:
            db.lotes_ingesta.replace_one({"_id": d["_id"]}, d, upsert=True)
    rep["colecciones"]["lotes_ingesta"] = {"documentos": db.lotes_ingesta.count_documents({})}

    spark = spark_session("ENSO-Carga-Mongo")
    fuentes = {
        "obs_tao": (lambda: spark.read.parquet(os.path.join(CURATED, "tao")), doc_tao),
        "sst_ersst": (lambda: spark.read.parquet(os.path.join(CURATED, "ersst")), doc_ersst),
        "enso_nino34": (lambda: spark.read.parquet(os.path.join(AGG, "enso_nino34"))
                        .withColumn("lote_id", F.lit(LOTE_DERIVADO["enso_nino34"])), doc_enso),
        "agg_tao_mensual": (lambda: spark.read.parquet(os.path.join(AGG, "agg_tao_mensual"))
                            .withColumn("lote_id", F.lit(LOTE_DERIVADO["agg_tao_mensual"])), doc_agg_tao),
        "agg_ersst_fase": (lambda: spark.read.parquet(os.path.join(AGG, "agg_ersst_fase"))
                           .withColumn("lote_id", F.lit(LOTE_DERIVADO["agg_ersst_fase"])), doc_agg_ersst),
    }
    for col in cols:
        if col not in fuentes:
            continue
        leer, constructor = fuentes[col]
        df = leer()
        if filtro_lotes:
            df = df.filter(F.col("lote_id").isin(filtro_lotes))
        esperado = {r["lote_id"]: r["count"] for r in df.groupBy("lote_id").count().collect()}
        t0 = datetime.now(timezone.utc)
        # 1) borrar por meta.lote_id (idempotencia)
        borrados = db[col].delete_many({"meta.lote_id": {"$in": list(esperado)}}).deleted_count
        # 2) insertar desde los executors de Spark.
        # En colecciones time-series se agrupa por lote y se ordena por la clave del metaField y la
        # fecha: cada bucket (lote, boya/celda) se llena de forma secuencial y se cierra, en vez de
        # mantener miles de buckets abiertos compitiendo por la cache de WiredTiger.
        if col in TS:
            clave = "boya_id" if col == "obs_tao" else "celda_id"
            df = (df.repartition(a.particiones, "lote_id")
                  .sortWithinPartitions("lote_id", clave, "fecha"))
        else:
            df = df.repartition(a.particiones)
        df.foreachPartition(escribir_particion(col, constructor))
        seg = (datetime.now(timezone.utc) - t0).total_seconds()
        # 3) conciliar por lote
        real = {x["_id"]: x["n"] for x in db[col].aggregate(
            [{"$match": {"meta.lote_id": {"$in": list(esperado)}}},
             {"$group": {"_id": "$meta.lote_id", "n": {"$sum": 1}}}])}
        dif = {k: (v, real.get(k, 0)) for k, v in esperado.items() if real.get(k, 0) != v}
        rep["colecciones"][col] = {"lotes": len(esperado), "docs_esperados": sum(esperado.values()),
                                   "docs_en_mongo": sum(real.values()), "borrados_previos": borrados,
                                   "lotes_con_diferencia": dif, "segundos": round(seg, 1),
                                   "docs_por_segundo": round(sum(real.values()) / seg, 1) if seg else None}
        for lid, n in real.items():
            db.lotes_ingesta.update_one({"_id": lid}, {"$set": {"estado": "cargado", f"docs_cargados.{col}": n,
                                                               "fecha_carga": datetime.now(timezone.utc)}})
        print(col, rep["colecciones"][col])
    rep["fin_utc"] = ahora_utc()
    ruta = os.path.join(RESULTADOS, "carga_mongo.json")
    previo = cargar_json(ruta) if os.path.exists(ruta) else {}
    previo.setdefault(a.registro, {}).update(rep["colecciones"] if a.registro == "colecciones"
                                             else {k: v for k, v in rep["colecciones"].items() if k != "lotes_ingesta"})
    if a.registro != "colecciones":
        previo[a.registro]["lotes_reprocesados"] = filtro_lotes
        previo[a.registro]["total_docs_despues"] = {k: db[k].count_documents({}) for k in cols if k in db.list_collection_names()}
    previo.update({k: v for k, v in rep.items() if k != "colecciones"})
    guardar_json(previo, ruta)
    spark.stop()
    c.close()


if __name__ == "__main__":
    main()
