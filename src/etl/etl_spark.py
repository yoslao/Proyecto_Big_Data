"""
Fase 3 - Tarea 3: ETL con Apache Spark (Tabla 15, etapas E1-E7).

  E1 Lectura                 raw/ (CSV TAO, CSV Kaggle, NetCDF global) -> DataFrames de texto/double
  E2 Validacion esquema/tipos columnas esperadas + try_cast; se cuentan fallos de conversion
  E3 Normalizacion           renombrado documentado, fechas (Year+1900), lon 0-360 -> -180..180
  E4 Calidad                 rangos fisicos: fuera de rango -> nulo (la fila se conserva)
  E5 Deduplicacion           obs_id = SHA-256 de la clave natural (deterministico)
  E6 Enriquecimiento         anio/mes/decada, celda ERSST 2x2, region Nino 3.4, anomalia 1991-2020
  E7 Escritura curada        Parquet particionado por fuente y anio

Regla estricta: NO se imputa ningun valor. Un campo ausente queda nulo en Parquet (que es
columnar) y se registra su nombre en `faltantes`; en MongoDB el campo se omite (ver carga).

Uso (dentro del contenedor spark):  python src/etl/etl_spark.py [--solo tao|ersst]
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import (CLIMA_BASE, CURATED, MANIFIESTO, NINO34, RANGOS, RAW, RESULTADOS,  # noqa: E402
                   ahora_utc, cargar_json, guardar_json, spark_session)

from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

# Mapeo documentado de columnas TAO (E3)
MAPEO_TAO = {
    "Observation": "obs_original",
    "Year": "anio_2d",
    "Month": "mes_original",
    "Day": "dia_original",
    "Date": "fecha_original",
    "Latitude": "lat",
    "Longitude": "lon",
    "Zonal Winds": "viento_zonal",
    "Meridional Winds": "viento_meridional",
    "Humidity": "humedad",
    "Air Temp": "temp_aire",
    "Sea Surface Temp": "sst",
}
VARS_TAO = ["viento_zonal", "viento_meridional", "humedad", "temp_aire", "sst"]
# Marcadores de ausencia propios de las fuentes (se tratan como "falta", no como valor)
MARCADORES_AUSENCIA = [".", "", "NA", "NaN", "nan", "null", "-999", "-999.0", "-9.96921e+36"]

METRICAS = {"generado_utc": None, "tao": {}, "ersst": {}}


def lotes_por_archivo():
    m = cargar_json(MANIFIESTO)["lotes"]
    return {r["archivo"]: r for r in m}


def es_ausente(c):
    return F.trim(c).isin(MARCADORES_AUSENCIA) | c.isNull()


def try_double(colname):
    return F.expr(f"try_cast(trim(`{colname}`) AS DOUBLE)")


def fallos_cast(df: DataFrame, col_texto, col_num):
    """Valores no ausentes en origen que no pudieron convertirse a numero."""
    return df.filter(~es_ausente(F.col(col_texto)) & F.col(col_num).isNull()).count()


def aplicar_rangos(df: DataFrame, variables):
    """E4: fuera de rango -> nulo. Registra el nombre en `fuera_rango`.

    Las marcas se materializan ANTES de anular: si se evaluaran despues, la expresion
    leeria la columna ya anulada y `fuera_rango` quedaria siempre vacio.
    """
    def fuera(v):
        lo, hi = RANGOS[v]
        return F.col(v).isNotNull() & ((F.col(v) <= lo) | (F.col(v) >= hi) | F.isnan(v))
    df = df.withColumn("fuera_rango", F.filter(F.array(*[F.when(fuera(v), F.lit(v)) for v in variables]),
                                               lambda x: x.isNotNull()))
    for v in variables:
        df = df.withColumn(v, F.when(F.array_contains("fuera_rango", v), F.lit(None).cast("double"))
                           .otherwise(F.col(v)))
    return df


def construir_faltantes(df: DataFrame, variables):
    return df.withColumn("faltantes", F.filter(
        F.array(*[F.when(F.col(v).isNull(), F.lit(v)) for v in variables]), lambda x: x.isNotNull()))


def lon_180(c):
    """0..360 -> -180..180 (180 se representa como -180)."""
    return F.when(c >= 180, c - 360).otherwise(c)


def celda_id(lat_c, lon_c):
    return F.concat_ws("_", F.format_number(lat_c, 0), F.format_number(lon_c, 0))


def celda_mas_cercana(lat, lon):
    """Centro de la celda ERSST 2x2 (lat pares -88..88, lon pares) mas cercana."""
    lat_c = F.least(F.greatest(F.round(lat / 2) * 2, F.lit(-88.0)), F.lit(88.0))
    lon_c = lon_180(F.pmod(F.round(lon / 2) * 2, F.lit(360.0)))
    return lat_c, lon_c


def en_nino34(lat, lon):
    return ((lat >= NINO34["lat_min"]) & (lat <= NINO34["lat_max"])
            & (lon >= NINO34["lon_min"]) & (lon <= NINO34["lon_max"]))


# Grilla nominal del arreglo TAO/TRITON (NOAA PMEL): latitudes y longitudes de fondeo
TAO_LAT = [-8, -5, -2, 0, 2, 5, 8]
TAO_LON = [137, 147, 156, 165, 180, -170, -155, -140, -125, -110, -95]


def _mas_cercano(c, valores, circular=False):
    """Expresion Spark: valor de `valores` mas cercano a la columna c (distancia circular en lon)."""
    def dist(v):
        return F.abs(F.pmod(c - F.lit(v) + 180, F.lit(360.0)) - 180) if circular else F.abs(c - F.lit(v))
    dmin = F.least(*[dist(v) for v in valores])
    sel = None
    for v in valores:
        sel = F.when(dist(v) == dmin, F.lit(v)) if sel is None else sel.when(dist(v) == dmin, F.lit(v))
    return sel, dmin


def asignar_boya_nominal(df: DataFrame):
    lat_n, dlat = _mas_cercano(F.col("lat"), TAO_LAT)
    lon_n, dlon = _mas_cercano(F.col("lon"), TAO_LON, circular=True)
    df = (df.withColumn("lat_nominal", lat_n).withColumn("lon_nominal", lon_n)
          .withColumn("dist_nominal_lat", F.round(dlat, 3)).withColumn("dist_nominal_lon", F.round(dlon, 3)))
    ln, lo = F.col("lat_nominal"), F.col("lon_nominal")
    df = df.withColumn("boya_id", F.concat(
        F.abs(ln).cast("string"), F.when(ln > 0, "N").when(ln < 0, "S").otherwise("N"),
        F.abs(lo).cast("string"), F.when(lo == 180, "").when(lo > 0, "E").otherwise("W")))
    return df.withColumn("en_posicion_nominal", (F.col("dist_nominal_lat") <= 1) & (F.col("dist_nominal_lon") <= 2))


def dedup(df: DataFrame, orden, nombre):
    w = Window.partitionBy("obs_id").orderBy(*orden)
    antes = df.count()
    ids = df.select("obs_id").distinct().count()
    out = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    despues = out.count()
    METRICAS[nombre]["E5_dedup"] = {"filas_antes": antes, "obs_id_distintos": ids,
                                     "filas_despues": despues, "duplicados_eliminados": antes - despues,
                                     "verificacion": despues == ids}
    return out


# =============================================================================
# TAO
# =============================================================================
def etl_tao(spark, lotes):
    m = METRICAS["tao"]
    archivos = sorted(os.path.join(RAW, "tao", n) for n in os.listdir(os.path.join(RAW, "tao"))
                      if n.lower().endswith(".csv"))
    # E1 Lectura (todo como texto para validar tipos explicitamente en E2)
    df = (spark.read.option("header", True).option("inferSchema", False)
          .option("ignoreLeadingWhiteSpace", True).option("ignoreTrailingWhiteSpace", True)
          .csv(archivos))
    df = df.toDF(*[c.strip() for c in df.columns])
    df = df.withColumn("archivo", F.element_at(F.split(F.input_file_name(), "/"), -1))
    m["E1_lectura"] = {"archivos": [os.path.basename(a) for a in archivos], "filas": df.count(),
                       "columnas": df.columns}

    # E2 Validacion de esquema y tipos
    faltan = [c for c in MAPEO_TAO if c not in df.columns]
    if faltan:
        raise ValueError(f"Esquema TAO invalido, faltan columnas: {faltan}")
    for orig, nuevo in MAPEO_TAO.items():
        df = df.withColumn(nuevo + "__txt", F.col(f"`{orig}`")).withColumn(nuevo, try_double(orig))
    m["E2_tipos"] = {"fallos_conversion": {n: fallos_cast(df, n + "__txt", n) for n in MAPEO_TAO.values()},
                     "ausentes_en_origen": {n: df.filter(es_ausente(F.col(n + "__txt"))).count()
                                            for n in MAPEO_TAO.values()}}

    # E3 Normalizacion: renombrado + fechas + ubicacion
    df = df.select("archivo", *MAPEO_TAO.values(), F.col("fecha_original__txt"))
    df = df.withColumn("anio", (F.col("anio_2d") + 1900).cast("int"))
    df = df.withColumn("fecha", F.expr(
        "try_to_timestamp(make_date(anio, cast(mes_original as int), cast(dia_original as int)))"))
    fecha_txt = F.lpad(F.col("fecha_original").cast("long").cast("string"), 6, "0")
    df = df.withColumn("fecha_consistente", F.date_format("fecha", "yyMMdd") == fecha_txt)
    invalidas = df.filter(F.col("fecha").isNull()).count()
    inconsistentes = df.filter(F.col("fecha").isNotNull() & ~F.col("fecha_consistente")).count()
    ubic_inval = df.filter(F.col("lat").isNull() | F.col("lon").isNull()
                           | (F.abs("lat") > 90) | (F.abs("lon") > 180)).count()
    m["E3_normalizacion"] = {"fechas_invalidas": invalidas, "fechas_inconsistentes_vs_Date": inconsistentes,
                             "ubicaciones_invalidas": ubic_inval,
                             "rango_fechas": [str(x) for x in df.agg(F.min("fecha"), F.max("fecha")).first()]}
    # Sin fecha o ubicacion valida no existe una observacion espacio-temporal: se rechaza y se cuenta.
    df = df.filter(F.col("fecha").isNotNull() & F.col("lat").isNotNull() & F.col("lon").isNotNull()
                   & (F.abs("lat") <= 90) & (F.abs("lon") <= 180))

    # Identificador de boya = fondeo nominal mas cercano del arreglo TAO/TRITON.
    # (Redondear al grado entero partia una misma boya a la deriva en ~219 ids falsos;
    #  el ajuste a la grilla nominal da 67 fondeos.) La posicion observada se conserva en lat/lon.
    df = asignar_boya_nominal(df)

    # E4 Calidad
    df = aplicar_rangos(df, VARS_TAO)
    df = construir_faltantes(df, VARS_TAO)
    m["E4_calidad"] = {"fuera_rango_a_nulo": {v: df.filter(F.array_contains("fuera_rango", v)).count()
                                              for v in VARS_TAO},
                       "nulos_tras_calidad": {v: df.filter(F.col(v).isNull()).count() for v in VARS_TAO}}

    # E5 Deduplicacion (clave natural: fuente + fecha + posicion original)
    df = df.withColumn("obs_id", F.sha2(F.concat_ws(
        "|", F.lit("tao"), F.date_format("fecha", "yyyy-MM-dd"), F.col("lat").cast("string"),
        F.col("lon").cast("string")), 256))
    df = dedup(df, [F.col("obs_original").asc()], "tao")

    # E6 Enriquecimiento
    lat_c, lon_c = celda_mas_cercana(F.col("lat"), F.col("lon"))
    lote_map = F.create_map(*[x for n, r in lotes.items() if r["zona"] == "tao"
                              for x in (F.lit(n), F.lit(r["lote_id"]))])
    df = (df.withColumn("mes", F.month("fecha")).withColumn("decada", (F.floor(F.col("anio") / 10) * 10).cast("int"))
          .withColumn("celda_ersst", celda_id(lat_c, lon_c))
          .withColumn("en_nino34", en_nino34(F.col("lat"), F.col("lon")))
          .withColumn("lote_id", lote_map[F.col("archivo")])
          .withColumn("fuente", F.lit("tao")))
    df = df.select("obs_id", "fuente", "lote_id", "archivo", "boya_id", "fecha", "anio", "mes", "decada",
                   "lat", "lon", "lat_nominal", "lon_nominal", "dist_nominal_lat", "dist_nominal_lon",
                   "en_posicion_nominal", "celda_ersst", "en_nino34", *VARS_TAO, "faltantes", "fuera_rango",
                   F.col("obs_original").cast("long").alias("origen_fila"),
                   F.col("fecha_original__txt").alias("origen_fecha"), "fecha_consistente")

    # E7 Escritura curada
    salida = os.path.join(CURATED, "tao")
    df.repartition("anio").write.mode("overwrite").partitionBy("fuente", "anio").parquet(salida)
    final = spark.read.parquet(salida)
    m["E7_escritura"] = {"ruta": "data/curated/tao", "filas_escritas": final.count(),
                         "particiones_anio": final.select("anio").distinct().count(),
                         "boyas": final.select("boya_id").distinct().count(),
                         "obs_fuera_posicion_nominal": final.filter(~F.col("en_posicion_nominal")).count()}
    print("TAO OK", m["E7_escritura"])


# =============================================================================
# ERSST (global NetCDF + extractos Kaggle)
# =============================================================================
def leer_netcdf(ruta):
    """Ejecutado en los executors. Emite solo celdas oceanicas (no _FillValue)."""
    import netCDF4
    import numpy as np
    nombre = os.path.basename(ruta)
    with netCDF4.Dataset(ruta) as ds:
        t = netCDF4.num2date(ds.variables["time"][:], ds.variables["time"].units)[0]
        lats = np.asarray(ds.variables["lat"][:], dtype="float64")
        lons = np.asarray(ds.variables["lon"][:], dtype="float64")
        sst = ds.variables["sst"][0, 0, :, :]
        ssta = ds.variables["ssta"][0, 0, :, :] if "ssta" in ds.variables else None
        msk = np.ma.getmaskarray(sst)
        sd = np.ma.getdata(sst)
        ad = np.ma.getdata(ssta) if ssta is not None else None
        am = np.ma.getmaskarray(ssta) if ssta is not None else None
        ii, jj = np.nonzero(~msk & np.isfinite(sd))
        for i, j in zip(ii.tolist(), jj.tolist()):
            a = None if (ad is None or am[i, j] or not np.isfinite(ad[i, j])) else float(ad[i, j])
            yield (nombre, int(t.year), int(t.month), float(lats[i]), float(lons[j]), float(sd[i, j]), a)


ESQ_NC = T.StructType([
    T.StructField("archivo", T.StringType()), T.StructField("nc_anio", T.IntegerType()),
    T.StructField("nc_mes", T.IntegerType()), T.StructField("lat", T.DoubleType()),
    T.StructField("lon_original", T.DoubleType()), T.StructField("sst", T.DoubleType()),
    T.StructField("ssta_noaa", T.DoubleType())])


def etl_ersst(spark, lotes):
    m = METRICAS["ersst"]
    # ---------- E1 lectura global (NetCDF distribuido) ----------
    dir_g = os.path.join(RAW, "ersst_global")
    ncs = sorted(os.path.join(dir_g, n) for n in os.listdir(dir_g) if n.endswith(".nc"))
    rdd = spark.sparkContext.parallelize(ncs, min(len(ncs), 192)).flatMap(leer_netcdf)
    g = spark.createDataFrame(rdd, ESQ_NC)
    g = (g.withColumn("fuente", F.lit("ersst_global"))
         .withColumn("fecha", F.to_timestamp(F.make_date(
             F.substring("archivo", 10, 4).cast("int"), F.substring("archivo", 14, 2).cast("int"), F.lit(1))))
         .withColumn("fecha_consistente", (F.year("fecha") == F.col("nc_anio")) & (F.month("fecha") == F.col("nc_mes")))
         .drop("nc_anio", "nc_mes"))
    g = g.persist()
    filas_g = g.count()
    esperado = sum(r["conteo"]["celdas_oceanicas"] for r in lotes.values() if r["zona"] == "ersst_global")
    m["E1_lectura_global"] = {"archivos": len(ncs), "celdas_oceanicas_leidas": filas_g,
                              "celdas_oceanicas_manifiesto": esperado, "concilia": filas_g == esperado}

    # ---------- E1 lectura Kaggle (CSV) ----------
    dir_k = os.path.join(RAW, "ersst_kaggle")
    kags = sorted(os.path.join(dir_k, n) for n in os.listdir(dir_k) if n.lower().endswith(".csv"))
    if not kags:
        print("AVISO: no hay extractos Kaggle en raw/ersst_kaggle; se procesa solo ERSST global")
        m["E1_lectura_kaggle"] = {"archivos": [], "filas": 0}
        return _ersst_comun(spark, lotes, m, g, None)
    k = (spark.read.option("header", True).option("inferSchema", False).csv(kags))
    k = k.toDF(*[c.strip().lower() for c in k.columns])
    k = k.withColumn("archivo", F.element_at(F.split(F.input_file_name(), "/"), -1))
    m["E1_lectura_kaggle"] = {"archivos": [os.path.basename(x) for x in kags], "columnas": k.columns,
                              "filas": k.count()}

    # ---------- E2 esquema y tipos (Kaggle) ----------
    faltan = [c for c in ("time", "lat", "lon", "sst") if c not in k.columns]
    if faltan:
        raise ValueError(f"Esquema Kaggle invalido, faltan: {faltan}")
    for c in ("lat", "lon", "sst"):
        k = k.withColumn(c + "__txt", F.col(c)).withColumn(c, try_double(c))
    m["E2_tipos_kaggle"] = {"fallos_conversion": {c: fallos_cast(k, c + "__txt", c) for c in ("lat", "lon", "sst")},
                            "sst_ausente_en_origen": k.filter(es_ausente(F.col("sst__txt"))).count()}
    k = k.withColumn("fecha", F.to_timestamp(F.coalesce(
        F.expr("try_to_timestamp(substr(trim(time), 1, 10), 'yyyy-MM-dd')"),
        F.expr("try_to_timestamp(trim(time), 'yyyy-MM')"))))
    k = k.withColumn("fecha", F.to_timestamp(F.trunc("fecha", "month")))
    if "year" in k.columns:
        k = k.withColumn("fecha_consistente", F.year("fecha") == F.expr("try_cast(year AS INT)"))
    else:
        k = k.withColumn("fecha_consistente", F.lit(True))
    sin_fecha = k.filter(F.col("fecha").isNull()).count()
    # Celdas continentales / relleno: sin SST no hay observacion -> se descartan (no se imputan)
    k_relleno = k.filter(F.col("sst").isNull()).count()
    k = k.filter(F.col("fecha").isNotNull() & F.col("sst").isNotNull())
    k = (k.withColumn("fuente", F.concat(F.lit("ersst_kaggle_"), F.regexp_replace(
            F.lower(F.regexp_replace("archivo", r"(?i)^ERSST_|\.csv$", "")), "[^a-z0-9]+", "_")))
         .withColumnRenamed("lon", "lon_original").withColumn("ssta_noaa", F.lit(None).cast("double"))
         .select("archivo", "lat", "lon_original", "sst", "ssta_noaa", "fuente", "fecha", "fecha_consistente"))
    m["E2_tipos_kaggle"].update({"filas_sin_fecha": sin_fecha, "filas_relleno_descartadas": k_relleno})
    return _ersst_comun(spark, lotes, m, g, k)


def _ersst_comun(spark, lotes, m, g, k):
    df = g if k is None else g.unionByName(k)

    # ---------- E3 normalizacion ----------
    convencion = df.groupBy("fuente").agg(F.min("lon_original").alias("min"), F.max("lon_original").alias("max"))
    conv = {r["fuente"]: [r["min"], r["max"]] for r in convencion.collect()}
    df = df.withColumn("lon", F.when(F.col("lon_original") > 180, F.col("lon_original") - 360)
                       .otherwise(F.col("lon_original")))
    df = df.withColumn("lon", F.when(F.col("lon") == 180, -180.0).otherwise(F.col("lon")))
    df = df.withColumn("anio", F.year("fecha")).withColumn("mes", F.month("fecha"))
    m["E3_normalizacion"] = {
        "rango_lon_original_por_fuente": conv,
        "fechas_inconsistentes": df.filter(~F.col("fecha_consistente")).count(),
        "ubicaciones_invalidas": df.filter((F.abs("lat") > 90) | (F.abs("lon") > 180)).count(),
        "rango_lon_normalizado": list(df.agg(F.min("lon"), F.max("lon")).first())}

    # ---------- E4 calidad ----------
    df = aplicar_rangos(df, ["sst"])
    df = construir_faltantes(df, ["sst", "ssta_noaa"])
    df = df.persist()
    m["E4_calidad"] = {"sst_fuera_rango_a_nulo": df.filter(F.size("fuera_rango") > 0).count()}

    # ---------- E5 deduplicacion ----------
    df = df.withColumn("obs_id", F.sha2(F.concat_ws(
        "|", F.col("fuente"), F.date_format("fecha", "yyyy-MM"), F.col("lat").cast("string"),
        F.col("lon_original").cast("string")), 256))
    df = dedup(df, [F.col("archivo").asc()], "ersst")

    # ---------- E6 enriquecimiento ----------
    lote_map = F.create_map(*[x for n, r in lotes.items() if r["zona"] in ("ersst_global", "ersst_kaggle")
                              for x in (F.lit(n), F.lit(r["lote_id"]))])
    df = (df.withColumn("decada", (F.floor(F.col("anio") / 10) * 10).cast("int"))
          .withColumn("celda_id", celda_id(F.col("lat"), F.col("lon")))
          .withColumn("en_nino34", en_nino34(F.col("lat"), F.col("lon")))
          .withColumn("lote_id", lote_map[F.col("archivo")]))
    # Anomalia respecto a la climatologia mensual por celda y fuente, periodo base 1991-2020
    clim = (df.filter(F.col("anio").between(*CLIMA_BASE) & F.col("sst").isNotNull())
            .groupBy("fuente", "celda_id", "mes").agg(F.avg("sst").alias("sst_clim"),
                                                      F.count("sst").alias("n_clim")))
    df = df.join(F.broadcast(clim), ["fuente", "celda_id", "mes"], "left")
    df = df.withColumn("anomalia", F.col("sst") - F.col("sst_clim"))
    df = df.withColumn("faltantes", F.when(F.col("anomalia").isNull(),
                                           F.array_union("faltantes", F.array(F.lit("anomalia"))))
                       .otherwise(F.col("faltantes")))
    df = df.select("obs_id", "fuente", "lote_id", "archivo", "celda_id", "fecha", "anio", "mes", "decada",
                   "lat", "lon", "lon_original", "en_nino34", "sst", "ssta_noaa", "sst_clim", "anomalia",
                   "faltantes", "fuera_rango", "fecha_consistente")

    # ---------- E7 escritura curada ----------
    salida = os.path.join(CURATED, "ersst")
    df.repartition("fuente", "anio").write.mode("overwrite").partitionBy("fuente", "anio").parquet(salida)
    final = spark.read.parquet(salida)
    m["E7_escritura"] = {"ruta": "data/curated/ersst",
                         "filas_por_fuente": {r["fuente"]: r["count"] for r in final.groupBy("fuente").count().collect()},
                         "filas_escritas": final.count(),
                         "particiones_fuente_anio": final.select("fuente", "anio").distinct().count()}
    g.unpersist()
    print("ERSST OK", m["E7_escritura"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--solo", choices=["tao", "ersst"])
    a = ap.parse_args()
    spark = spark_session("ENSO-ETL")
    lotes = lotes_por_archivo()
    ruta = os.path.join(RESULTADOS, "etl_metricas.json")
    if os.path.exists(ruta):
        METRICAS.update(cargar_json(ruta))
    if a.solo in (None, "tao"):
        METRICAS["tao"] = {}
        etl_tao(spark, lotes)
    if a.solo in (None, "ersst"):
        METRICAS["ersst"] = {}
        etl_ersst(spark, lotes)
    METRICAS["generado_utc"] = ahora_utc()
    guardar_json(METRICAS, ruta)
    spark.stop()


if __name__ == "__main__":
    main()
