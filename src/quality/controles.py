"""
Fase 3 - Tarea 7: Controles de calidad (Tabla 17), ejecutados sobre datos reales.

C1  Integridad SHA-256           raw/ recalculado == manifiesto == lotes_ingesta (Mongo)
C2  Conciliacion de filas        fuente -> curada (+rechazos +duplicados) -> MongoDB, por fuente y lote
C3  Esquema y tipos              esquema Parquet esperado + $jsonSchema (0 violaciones) en las 6 colecciones
C4  Fechas                       sin nulos, consistentes con la columna original, rango esperado, UTC 00:00
C5  Ubicaciones                  lat/lon en rango, lon = lon_original mod 360, GeoJSON [lon,lat]
C6  Completitud / ausentes       faltantes == campos nulos (exacto); sin centinelas 0 / "" introducidos
C7  Duplicados                   obs_id unico en curada y en MongoDB
C8  Rangos fisicos               0 valores fuera de rango en curada y MongoDB
C9  Coherencia Kaggle vs global  misma celda/mes: diferencias SST (se esperan ~0 si es la misma fuente)
C10 Coherencia de agregados      MapReduce vs groupBy independiente; Parquet vs Mongo; ONI vs NOAA CPC
C11 Trazabilidad                 meta.lote_id en lotes_ingesta; origen.archivo en el lote; fila TAO -> raw
"""
import csv
import json
import os
import sys
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mongo"))
from comun import (AGG, CURATED, DATA, MANIFIESTO, RANGOS, RAW, RESULTADOS, ahora_utc,  # noqa: E402
                   cargar_json, guardar_json, sha256_archivo, spark_session)
from cargar_mongo import VALIDADORES, cliente  # noqa: E402

from pyspark.sql import functions as F  # noqa: E402

VARS_TAO = ["viento_zonal", "viento_meridional", "humedad", "temp_aire", "sst"]
ONI_URL = "https://www.cpc.ncep.noaa.gov/data/indices/oni.ascii.txt"
RES = []


def control(cid, nombre, criterio, resultado, pasa):
    RES.append({"id": cid, "control": nombre, "criterio": criterio, "estado": "PASA" if pasa else "FALLA",
                "resultado": resultado})
    print(f"[{'PASA' if pasa else 'FALLA'}] {cid} {nombre}")


def main():
    spark = spark_session("ENSO-Calidad")
    c, db = cliente()
    man = cargar_json(MANIFIESTO)["lotes"]
    etl = cargar_json(os.path.join(RESULTADOS, "etl_metricas.json"))
    ruta_carga = os.path.join(RESULTADOS, "carga_mongo.json")
    carga = cargar_json(ruta_carga) if os.path.exists(ruta_carga) else {"colecciones": {}}
    tao = spark.read.parquet(os.path.join(CURATED, "tao")).persist()
    er = spark.read.parquet(os.path.join(CURATED, "ersst")).persist()

    # ---------------------------------------------------------------- C1
    malos, lotes_mongo = [], {d["_id"]: d for d in db.lotes_ingesta.find()}
    sha_mongo = {a["archivo"]: a["sha256"] for d in lotes_mongo.values() for a in d["archivos"] if "sha256" in a}
    for r in man:
        s = sha256_archivo(os.path.join(RAW, r["ruta_raw"]))
        if s != r["sha256"] or sha_mongo.get(r["archivo"]) != s:
            malos.append(r["archivo"])
    control("C1", "Integridad SHA-256", "SHA-256 recalculado de cada archivo en raw/ = manifiesto = lotes_ingesta",
            {"archivos_verificados": len(man), "discrepancias": malos}, not malos)

    # ---------------------------------------------------------------- C2
    filas_tao_fuente = sum(r["conteo"]["filas"] for r in man if r["zona"] == "tao")
    t = etl["tao"]
    rech_tao = t["E1_lectura"]["filas"] - t["E5_dedup"]["filas_antes"]
    dup_tao = t["E5_dedup"]["duplicados_eliminados"]
    cur_tao = tao.count()
    cel_glob = sum(r["conteo"]["celdas_oceanicas"] for r in man if r["zona"] == "ersst_global")
    cur_por_fuente = {r["fuente"]: r["count"] for r in er.groupBy("fuente").count().collect()}
    filas_kag = sum(r["conteo"]["filas"] for r in man if r["zona"] == "ersst_kaggle")
    ek = etl["ersst"].get("E2_tipos_kaggle", {})
    descart_kag = ek.get("filas_relleno_descartadas", 0) + ek.get("filas_sin_fecha", 0)
    dup_er = etl["ersst"]["E5_dedup"]["duplicados_eliminados"]
    cur_kag = sum(v for k, v in cur_por_fuente.items() if k.startswith("ersst_kaggle"))
    mongo_tao = db.obs_tao.count_documents({})
    mongo_er = {x["_id"]: x["n"] for x in db.sst_ersst.aggregate([{"$group": {"_id": "$meta.fuente", "n": {"$sum": 1}}}])}
    r2 = {
        "tao": {"filas_fuente": filas_tao_fuente, "rechazadas_sin_fecha_o_ubicacion": rech_tao,
                "duplicados": dup_tao, "curada": cur_tao, "mongo_obs_tao": mongo_tao,
                "ecuacion": f"{filas_tao_fuente} = {cur_tao} + {rech_tao} + {dup_tao}"},
        "ersst_global": {"celdas_oceanicas_fuente": cel_glob, "curada": cur_por_fuente.get("ersst_global", 0),
                         "mongo": mongo_er.get("ersst_global", 0)},
        "ersst_kaggle": {"filas_fuente": filas_kag, "descartadas_sin_sst_o_fecha": descart_kag,
                         "duplicados_ersst_total": dup_er, "curada": cur_kag,
                         "mongo": sum(v for k, v in mongo_er.items() if k.startswith("ersst_kaggle"))},
        "lotes_con_diferencia_en_carga": {k: v.get("lotes_con_diferencia") for k, v in carga["colecciones"].items()
                                          if v.get("lotes_con_diferencia")},
    }
    ok2 = (filas_tao_fuente == cur_tao + rech_tao + dup_tao and cur_tao == mongo_tao
           and cel_glob == r2["ersst_global"]["curada"]
           and r2["ersst_global"]["curada"] == r2["ersst_global"]["mongo"]
           and filas_kag == cur_kag + descart_kag + dup_er and cur_kag == r2["ersst_kaggle"]["mongo"]
           and not r2["lotes_con_diferencia_en_carga"])
    control("C2", "Conciliacion de filas", "fuente = curada + rechazadas + duplicados; curada = MongoDB (por fuente y lote)",
            r2, ok2)

    # ---------------------------------------------------------------- C3
    esperado_tao = {"obs_id": "string", "fecha": "timestamp", "lat": "double", "lon": "double", "faltantes": "array<string>",
                    **{v: "double" for v in VARS_TAO}}
    esperado_er = {"obs_id": "string", "fecha": "timestamp", "lat": "double", "lon": "double", "lon_original": "double",
                   "sst": "double", "anomalia": "double", "faltantes": "array<string>"}
    tipos_t, tipos_e = dict(tao.dtypes), dict(er.dtypes)
    dif_esq = {f"tao.{k}": tipos_t.get(k) for k, v in esperado_tao.items() if tipos_t.get(k) != v}
    dif_esq.update({f"ersst.{k}": tipos_e.get(k) for k, v in esperado_er.items() if tipos_e.get(k) != v})
    viol = {}
    for col, esq in VALIDADORES.items():
        viol[col] = db[col].count_documents({"$nor": [{"$jsonSchema": esq}]})
    control("C3", "Esquema y tipos", "tipos Parquet esperados y 0 documentos que violan el $jsonSchema documentado",
            {"diferencias_parquet": dif_esq, "violaciones_jsonSchema": viol,
             "nota": "obs_tao/sst_ersst son time-series (MongoDB 7.0 no admite validator): se verifica por consulta"},
            not dif_esq and not any(viol.values()))

    # ---------------------------------------------------------------- C4
    r4 = {
        "tao_fechas_nulas": tao.filter(F.col("fecha").isNull()).count(),
        "tao_inconsistentes_vs_Date": tao.filter(~F.col("fecha_consistente")).count(),
        "tao_rango": [str(x) for x in tao.agg(F.min("fecha"), F.max("fecha")).first()],
        "ersst_fechas_nulas": er.filter(F.col("fecha").isNull()).count(),
        "ersst_inconsistentes": er.filter(~F.col("fecha_consistente")).count(),
        "ersst_no_dia_1": er.filter(F.dayofmonth("fecha") != 1).count(),
        "ersst_rango_por_fuente": {r["fuente"]: [str(r[1]), str(r[2])] for r in
                                   er.groupBy("fuente").agg(F.min("fecha"), F.max("fecha")).collect()},
        "mongo_fechas_no_medianoche_utc": sum(db[col].count_documents({"$expr": {"$ne": [
            {"$dateTrunc": {"date": "$fecha", "unit": "day", "timezone": "UTC"}}, "$fecha"]}})
            for col in ("obs_tao", "sst_ersst")),
        "mongo_fecha_no_date": sum(db[col].count_documents({"fecha": {"$not": {"$type": "date"}}})
                                   for col in ("obs_tao", "sst_ersst", "enso_nino34", "agg_tao_mensual")),
    }
    ok4 = (r4["tao_fechas_nulas"] == r4["tao_inconsistentes_vs_Date"] == r4["ersst_fechas_nulas"]
           == r4["ersst_inconsistentes"] == r4["ersst_no_dia_1"] == r4["mongo_fechas_no_medianoche_utc"]
           == r4["mongo_fecha_no_date"] == 0
           and r4["tao_rango"][0] >= "1980" and r4["tao_rango"][1] < "1999" and r4["ersst_rango_por_fuente"]["ersst_global"][0].startswith("1980-01")
           and all(v[0].startswith("1854-01") for k, v in r4["ersst_rango_por_fuente"].items() if k != "ersst_global"))
    control("C4", "Fechas", "0 nulas, 0 inconsistentes con Date/archivo, TAO en 1980-1998, ERSST global desde 1980-01 y Kaggle desde 1854-01, UTC",
            r4, ok4)

    # ---------------------------------------------------------------- C5
    r5 = {
        "tao_fuera_rango": tao.filter((F.abs("lat") > 90) | (F.abs("lon") > 180)).count(),
        "ersst_fuera_rango": er.filter((F.abs("lat") > 90) | (F.col("lon") < -180) | (F.col("lon") >= 180)).count(),
        "ersst_lon_no_congruente_mod360": er.filter(F.pmod(F.col("lon") - F.col("lon_original"), F.lit(360.0)) != 0).count(),
        "ersst_lon_original_rango_por_fuente": {r["fuente"]: [r[1], r[2]] for r in
                                                er.groupBy("fuente").agg(F.min("lon_original"), F.max("lon_original")).collect()},
        "mongo_geojson_invalido": sum(db[col].count_documents({"$or": [
            {"ubicacion.type": {"$ne": "Point"}},
            {"$expr": {"$gt": [{"$abs": {"$arrayElemAt": ["$ubicacion.coordinates", 0]}}, 180]}},
            {"$expr": {"$gt": [{"$abs": {"$arrayElemAt": ["$ubicacion.coordinates", 1]}}, 90]}}]})
            for col in ("obs_tao", "sst_ersst", "agg_tao_mensual", "agg_ersst_fase")),
        "boyas_tao": tao.select("boya_id").distinct().count(),
    }
    control("C5", "Ubicaciones", "lat/lon en rango, lon -180..180 congruente con lon_original (mod 360), GeoJSON valido",
            r5, r5["tao_fuera_rango"] == r5["ersst_fuera_rango"] == r5["ersst_lon_no_congruente_mod360"]
            == r5["mongo_geojson_invalido"] == 0)

    # ---------------------------------------------------------------- C6
    incoh_t = tao.filter(F.array_sort("faltantes") != F.array_sort(F.filter(
        F.array(*[F.when(F.col(v).isNull(), F.lit(v)) for v in VARS_TAO]), lambda x: x.isNotNull()))).count()
    incoh_m = 0
    for v in VARS_TAO:
        incoh_m += db.obs_tao.count_documents({v: {"$exists": False}, "faltantes": {"$ne": v}})
        incoh_m += db.obs_tao.count_documents({v: {"$exists": True}, "faltantes": v})
        # {v: None} tambien coincide con campos AUSENTES; se busca solo el null explicito
        incoh_m += db.obs_tao.count_documents({v: {"$type": "null"}})
    # Sin centinelas introducidos: los ceros en curada no superan los ceros en origen
    raw_ceros = {v: 0 for v in VARS_TAO}
    mapeo = {"Zonal Winds": "viento_zonal", "Meridional Winds": "viento_meridional", "Humidity": "humedad",
             "Air Temp": "temp_aire", "Sea Surface Temp": "sst"}
    for r in man:
        if r["zona"] != "tao":
            continue
        with open(os.path.join(RAW, r["ruta_raw"]), newline="") as f:
            rd = csv.DictReader(f)
            rd.fieldnames = [x.strip() for x in rd.fieldnames]
            for fila in rd:
                for k, v in mapeo.items():
                    try:
                        if float(fila[k]) == 0.0:
                            raw_ceros[v] += 1
                    except (ValueError, TypeError):
                        pass
    cur_ceros = {v: tao.filter(F.col(v) == 0.0).count() for v in VARS_TAO}
    completitud = {v: round(100 * tao.filter(F.col(v).isNotNull()).count() / cur_tao, 3) for v in VARS_TAO}
    r6 = {"tao_completitud_pct": completitud, "tao_faltantes_incoherentes_parquet": incoh_t,
          "tao_faltantes_incoherentes_mongo": incoh_m, "ceros_origen": raw_ceros, "ceros_curada": cur_ceros,
          "ersst_anomalia_ausente": er.filter(F.col("anomalia").isNull()).count(),
          "ersst_faltantes_incoherentes": er.filter(F.col("anomalia").isNull() & ~F.array_contains("faltantes", "anomalia")).count(),
          "mongo_strings_vacios": sum(db[col].count_documents({"$or": [{k: ""} for k in ("meta.lote_id", "obs_id")]})
                                      for col in ("obs_tao", "sst_ersst"))}
    ok6 = (incoh_t == incoh_m == r6["ersst_faltantes_incoherentes"] == r6["mongo_strings_vacios"] == 0
           and all(cur_ceros[v] <= raw_ceros[v] for v in VARS_TAO))
    control("C6", "Completitud / ausentes", "faltantes == campos nulos (Parquet y Mongo); 0 nulos explicitos; "
            "sin ceros ni cadenas vacias introducidos (ceros curada <= ceros origen)", r6, ok6)

    # ---------------------------------------------------------------- C7
    r7 = {"curada_tao_dup": cur_tao - tao.select("obs_id").distinct().count(),
          "curada_ersst_dup": er.count() - er.select("obs_id").distinct().count()}
    for col in ("obs_tao", "sst_ersst"):
        r7[f"mongo_{col}_dup"] = len(list(db[col].aggregate(
            [{"$group": {"_id": "$obs_id", "n": {"$sum": 1}}}, {"$match": {"n": {"$gt": 1}}}, {"$limit": 10}],
            allowDiskUse=True)))
    r7["etl_dedup"] = {"tao": etl["tao"]["E5_dedup"], "ersst": etl["ersst"]["E5_dedup"]}
    control("C7", "Duplicados", "obs_id (SHA-256 de clave natural) unico en curada y MongoDB", r7,
            not any(v for k, v in r7.items() if k != "etl_dedup"))

    # ---------------------------------------------------------------- C8
    r8 = {}
    for v in VARS_TAO:
        lo, hi = RANGOS[v]
        r8[f"curada_tao_{v}"] = tao.filter((F.col(v) <= lo) | (F.col(v) >= hi)).count()
        r8[f"mongo_obs_tao_{v}"] = db.obs_tao.count_documents({"$or": [{v: {"$lte": lo}}, {v: {"$gte": hi}}]})
    lo, hi = RANGOS["sst"]
    r8["curada_ersst_sst"] = er.filter((F.col("sst") <= lo) | (F.col("sst") >= hi)).count()
    r8["mongo_sst_ersst_sst"] = db.sst_ersst.count_documents({"$or": [{"sst": {"$lte": lo}}, {"sst": {"$gte": hi}}]})
    r8["etl_fuera_rango_a_nulo"] = {"tao": etl["tao"]["E4_calidad"]["fuera_rango_a_nulo"],
                                    "ersst": etl["ersst"]["E4_calidad"]}
    control("C8", "Rangos fisicos", "0 valores fuera de viento(-50,50), humedad(0,100), temp_aire(-10,45), sst(-2,40)",
            r8, not any(v for k, v in r8.items() if not k.startswith("etl")))

    # ---------------------------------------------------------------- C9
    g = er.filter(F.col("fuente") == "ersst_global").select("fecha", "lat", "lon", F.col("sst").alias("sst_g"))
    k_todo = er.filter(F.col("fuente").startswith("ersst_kaggle")).select("fuente", "fecha", "lat", "lon",
                                                                          F.col("sst").alias("sst_k"))
    # Solo es comparable el periodo comun: ERSST global se ingesta desde 1980-01; Kaggle desde 1854.
    g_min, g_max = g.agg(F.min("fecha"), F.max("fecha")).first()
    k = k_todo.filter(F.col("fecha").between(g_min, g_max))
    fuera_solape = {r["fuente"]: r["count"] for r in
                    k_todo.filter(~F.col("fecha").between(g_min, g_max)).groupBy("fuente").count().collect()}
    j = k.join(g, ["fecha", "lat", "lon"], "left").withColumn("dif", F.col("sst_k") - F.col("sst_g"))
    r9 = {"periodo_comparado": [str(g_min), str(g_max)], "filas_kaggle_fuera_del_periodo_comun": fuera_solape}
    for row in j.groupBy("fuente").agg(
            F.count("*").alias("filas_kaggle"), F.count("sst_g").alias("emparejadas"),
            F.avg("dif").alias("dif_media"), F.avg(F.abs("dif")).alias("dif_abs_media"),
            F.max(F.abs("dif")).alias("dif_abs_max"), F.expr("percentile_approx(abs(dif), 0.99)").alias("p99_abs"),
            F.corr("sst_k", "sst_g").alias("correlacion"),
            F.sum(F.when(F.abs("dif") <= 0.01, 1).otherwise(0)).alias("iguales_0_01"),
            F.min("fecha").alias("desde"), F.max("fecha").alias("hasta")).collect():
        d = row.asDict()
        d["pct_emparejadas"] = round(100 * d["emparejadas"] / d["filas_kaggle"], 4)
        d["pct_iguales_0_01C"] = round(100 * d["iguales_0_01"] / max(d["emparejadas"], 1), 4)
        r9[d.pop("fuente")] = {kk: (str(vv) if kk in ("desde", "hasta") else vv) for kk, vv in d.items()}
    # Desde cuando aparecen diferencias (> 0.001 C): indica revisiones de NOAA posteriores a la extraccion Kaggle
    for row in (j.filter(F.abs("dif") > 0.001).groupBy("fuente")
                .agg(F.min("fecha").alias("primera"), F.count("*").alias("n")).collect()):
        r9[row["fuente"]]["primer_mes_con_dif_>0.001C"] = str(row["primera"])[:7]
        r9[row["fuente"]]["filas_con_dif_>0.001C"] = row["n"]
        previas = j.filter((F.col("fuente") == row["fuente"]) & (F.col("fecha") < row["primera"])
                           & F.col("sst_g").isNotNull())
        r9[row["fuente"]]["filas_identicas_antes_de_esa_fecha"] = previas.count()
    os.makedirs(os.path.join(RESULTADOS, "c9"), exist_ok=True)
    (j.filter(F.col("sst_g").isNotNull()).sample(fraction=min(1.0, 200000 / max(1, k.count())), seed=42)
     .toPandas().to_parquet(os.path.join(RESULTADOS, "c9", "muestra_kaggle_vs_global.parquet")))
    (j.groupBy("fuente", "fecha").agg(F.avg("sst_k").alias("sst_k"), F.avg("sst_g").alias("sst_g"))
     .toPandas().to_parquet(os.path.join(RESULTADOS, "c9", "serie_kaggle_vs_global.parquet")))
    por_fuente = [v for kk, v in r9.items() if kk.startswith("ersst_kaggle")]
    ok9 = bool(por_fuente) and all(v["pct_emparejadas"] >= 99 and v["correlacion"] and v["correlacion"] > 0.99
                                   for v in por_fuente)
    control("C9", "Coherencia Kaggle vs global", "en el periodo comun, >=99% de filas Kaggle emparejan con ERSST "
            "global (misma celda/mes) "
            "y correlacion > 0.99 -> misma fuente", r9, ok9)

    # ---------------------------------------------------------------- C10
    at = spark.read.parquet(os.path.join(AGG, "agg_tao_mensual"))
    ref = tao.groupBy("boya_id", "anio", "mes").agg(
        *[F.avg(v).alias(f"{v}_prom_ref") for v in VARS_TAO], *[F.stddev_samp(v).alias(f"{v}_desv_ref") for v in VARS_TAO],
        *[F.min(v).alias(f"{v}_min_ref") for v in VARS_TAO], *[F.max(v).alias(f"{v}_max_ref") for v in VARS_TAO],
        *[F.count(v).alias(f"{v}_n_ref") for v in VARS_TAO])
    jj = at.join(ref, ["boya_id", "anio", "mes"], "full_outer")
    exprs = []
    for v in VARS_TAO:
        for s in ("prom", "desv", "min", "max", "n"):
            a, b = F.col(f"{v}_{s}"), F.col(f"{v}_{s}_ref")
            # n: MapReduce omite el acumulador de un grupo sin datos (n ausente) y groupBy da 0 -> equivalentes.
            # Resto de estadisticos: ambos deben ser nulos a la vez o coincidir.
            penal = F.lit(0) if s == "n" else F.when(a.isNull() != b.isNull(), 1e9).otherwise(0)
            exprs.append(F.max(F.abs(F.coalesce(a, F.lit(0)).cast("double") - F.coalesce(b, F.lit(0)).cast("double"))
                               + penal).alias(f"{v}_{s}"))
    dif_t1 = jj.agg(*exprs).first().asDict()
    grupos_t1 = (at.count(), ref.count())
    ae = spark.read.parquet(os.path.join(AGG, "agg_ersst_fase"))
    en = spark.read.parquet(os.path.join(AGG, "enso_nino34")).select("fecha", "fase")
    ref2 = (er.filter(F.col("fuente") == "ersst_global").join(en, "fecha")
            .withColumn("periodo", F.concat(F.col("decada").cast("string"), F.lit("s")))
            .groupBy("celda_id", "fase", "periodo").agg(F.avg("sst").alias("r_sst"), F.count("sst").alias("r_n"),
                                                        F.avg("anomalia").alias("r_anom")))
    j2 = ae.join(ref2, ["celda_id", "fase", "periodo"], "full_outer")
    dif_t2 = j2.agg(F.max(F.abs(F.col("sst_prom") - F.col("r_sst"))).alias("sst_prom"),
                    F.max(F.abs(F.col("n_meses") - F.col("r_n"))).alias("n"),
                    F.max(F.abs(F.col("anom_prom") - F.col("r_anom"))).alias("anom_prom"),
                    F.sum(F.when(F.col("sst_prom").isNull() | F.col("r_sst").isNull(), 1).otherwise(0)).alias("sin_par")
                    ).first().asDict()
    mongo_vs_parquet = {"agg_tao_mensual": (db.agg_tao_mensual.count_documents({}), at.count()),
                        "agg_ersst_fase": (db.agg_ersst_fase.count_documents({}), ae.count()),
                        "enso_nino34": (db.enso_nino34.count_documents({}),
                                        spark.read.parquet(os.path.join(AGG, "enso_nino34")).count())}
    # ONI oficial NOAA CPC (referencia externa, no se suma al volumen)
    ruta_oni = os.path.join(DATA, "reference", "oni.ascii.txt")
    os.makedirs(os.path.dirname(ruta_oni), exist_ok=True)
    if not os.path.exists(ruta_oni):
        req = urllib.request.Request(ONI_URL, headers={"User-Agent": "Mozilla/5.0 (academic pipeline)"})
        with urllib.request.urlopen(req, timeout=60) as resp, open(ruta_oni, "wb") as f:
            f.write(resp.read())
    temporadas = ["DJF", "JFM", "FMA", "MAM", "AMJ", "MJJ", "JJA", "JAS", "ASO", "SON", "OND", "NDJ"]
    oficial = []
    with open(ruta_oni) as f:
        next(f)
        for ln in f:
            p = ln.split()
            if len(p) == 4:
                oficial.append((int(p[1]), temporadas.index(p[0]) + 1, float(p[3])))
    of = spark.createDataFrame(oficial, ["anio", "mes", "oni_cpc"])
    ours = spark.read.parquet(os.path.join(AGG, "enso_nino34")).select("anio", "mes", "oni", "fase")
    cmp_ = ours.join(of, ["anio", "mes"]).filter(F.col("oni").isNotNull())
    # Fase oficial con la misma regla de 5 temporadas sobre el ONI CPC
    pdc = cmp_.orderBy("anio", "mes").toPandas()
    s = (pdc["oni_cpc"] >= 0.5).astype(int) - (pdc["oni_cpc"] <= -0.5).astype(int)
    grp = (s != s.shift()).cumsum()
    largo = s.groupby(grp).transform("size")
    pdc["fase_cpc"] = ["El Nino" if (x == 1 and n >= 5) else "La Nina" if (x == -1 and n >= 5) else "Neutral"
                       for x, n in zip(s, largo)]
    pdc.to_parquet(os.path.join(RESULTADOS, "c9", "oni_vs_cpc.parquet"))
    oni = {"meses_comparados": int(len(pdc)), "desde": f"{pdc.anio.iloc[0]}-{pdc.mes.iloc[0]:02d}",
           "hasta": f"{pdc.anio.iloc[-1]}-{pdc.mes.iloc[-1]:02d}",
           "correlacion": float(pdc["oni"].corr(pdc["oni_cpc"])),
           "dif_abs_media": float((pdc["oni"] - pdc["oni_cpc"]).abs().mean()),
           "dif_abs_max": float((pdc["oni"] - pdc["oni_cpc"]).abs().max()),
           "pct_meses_dif_<=0.1": float(100 * ((pdc["oni"] - pdc["oni_cpc"]).abs() <= 0.1).mean()),
           "concordancia_fase_pct": float(100 * (pdc["fase"] == pdc["fase_cpc"]).mean())}
    r10 = {"trabajo1_max_dif_vs_groupBy": dif_t1, "trabajo1_grupos_mapreduce_vs_ref": grupos_t1,
           "trabajo2_max_dif_vs_groupBy": dif_t2, "mongo_vs_parquet": mongo_vs_parquet, "oni_vs_noaa_cpc": oni}
    ok10 = (max(dif_t1.values()) < 1e-6 and grupos_t1[0] == grupos_t1[1] and dif_t2["sin_par"] == 0
            and dif_t2["sst_prom"] < 1e-6 and dif_t2["n"] == 0
            and all(a == b for a, b in mongo_vs_parquet.values()) and oni["correlacion"] > 0.98)
    control("C10", "Coherencia de agregados", "MapReduce = groupBy independiente (|dif|<1e-6); Mongo = Parquet; "
            "ONI propio vs ONI oficial NOAA CPC: correlacion > 0.98", r10, ok10)

    # ---------------------------------------------------------------- C11
    ids = set(lotes_mongo)
    huerfanos = {}
    for col in ("obs_tao", "sst_ersst", "enso_nino34", "agg_tao_mensual", "agg_ersst_fase"):
        usados = db[col].distinct("meta.lote_id")
        huerfanos[col] = sorted(set(usados) - ids)
    archivos_lote = {lid: {a["archivo"] for a in d["archivos"]} for lid, d in lotes_mongo.items()}
    mal_archivo = 0
    for col in ("obs_tao", "sst_ersst"):
        for x in db[col].aggregate([{"$group": {"_id": {"l": "$meta.lote_id", "a": "$origen.archivo"}}}],
                                   allowDiskUse=True):
            if x["_id"]["a"] not in archivos_lote.get(x["_id"]["l"], set()):
                mal_archivo += 1
    # Rastreo de una muestra de 200 observaciones TAO hasta su fila en el CSV crudo
    muestra = list(db.obs_tao.aggregate([{"$sample": {"size": 200}}]))
    crudo = {}
    for r in man:
        if r["zona"] == "tao":
            with open(os.path.join(RAW, r["ruta_raw"]), newline="") as f:
                rd = csv.DictReader(f)
                rd.fieldnames = [x.strip() for x in rd.fieldnames]
                for fila in rd:
                    crudo[(r["archivo"], int(float(fila["Observation"])))] = fila
    rastreo_ok = 0
    for d in muestra:
        fila = crudo.get((d["origen"]["archivo"], d["origen"]["fila"]))
        if fila is None:
            continue
        ok = fila["Date"].strip() == d["origen"]["fecha_original"].strip()
        if "sst" in d:
            ok = ok and abs(float(fila["Sea Surface Temp"]) - d["sst"]) < 1e-9
        rastreo_ok += ok
    r11 = {"lote_id_huerfanos": huerfanos, "pares_lote_archivo_inconsistentes": mal_archivo,
           "muestra_tao_rastreada": len(muestra), "muestra_tao_coincide_con_raw": rastreo_ok,
           "lotes_en_lotes_ingesta": len(ids)}
    control("C11", "Trazabilidad", "todo meta.lote_id existe en lotes_ingesta; origen.archivo pertenece al lote; "
            "muestra TAO coincide con su fila cruda", r11,
            not any(huerfanos.values()) and mal_archivo == 0 and rastreo_ok == len(muestra))

    guardar_json({"generado_utc": ahora_utc(), "resumen": {x["id"]: x["estado"] for x in RES}, "controles": RES},
                 os.path.join(RESULTADOS, "controles_calidad.json"))
    print(json.dumps({x["id"]: x["estado"] for x in RES}))
    spark.stop()


if __name__ == "__main__":
    main()
