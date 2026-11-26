"""
Fase 3 - Tarea 4 / Etapa E8: Trabajos de agregacion (Tabla 16) sobre Spark.

  Trabajo 3 (primero, porque los otros dependen de la fase): indice Nino 3.4 mensual
            (media ponderada por cos(lat) sobre ERSST global), anomalia respecto a
            climatologia movil de 30 anios estilo CPC, ONI = media movil centrada de
            3 meses (funciones de ventana), fase con regla de persistencia de 5
            temporadas solapadas consecutivas (>= +0.5 Nino, <= -0.5 Nina).
  Trabajo 1: estadisticas mensuales por boya TAO (prom, desv. estandar, min, max, n)
            -> MapReduce: map (clave=(boya,anio,mes)) + reduceByKey con combinador
               paralelo de Welford/Chan (asociativo y conmutativo).
  Trabajo 2: promedio de SST y anomalia por celda ERSST + fase ENSO + periodo (decada)
            -> MapReduce igual al anterior tras un map-side join con la fase.
"""
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import AGG, CURATED, RESULTADOS, ahora_utc, guardar_json, spark_session  # noqa: E402

from pyspark.sql import Row, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

VARS_TAO = ["viento_zonal", "viento_meridional", "humedad", "temp_aire", "sst"]
UMBRAL = 0.5
PERSISTENCIA = 5


# ------------------------------------------------------------------ combinador MapReduce
def acc_nuevo(x):
    """Acumulador (n, media, M2, min, max) para un valor; None si el valor falta (no se imputa)."""
    return None if x is None else (1, x, 0.0, x, x)


def acc_merge(a, b):
    if a is None:
        return b
    if b is None:
        return a
    na, ma, m2a, mina, maxa = a
    nb, mb, m2b, minb, maxb = b
    n = na + nb
    d = mb - ma
    return (n, ma + d * nb / n, m2a + m2b + d * d * na * nb / n, min(mina, minb), max(maxa, maxb))


def acc_final(a):
    if a is None:
        return None
    n, media, m2, mn, mx = a
    return {"n": n, "prom": media, "desv": math.sqrt(m2 / (n - 1)) if n > 1 else None, "min": mn, "max": mx}


def merge_tuplas(t1, t2):
    return tuple(acc_merge(a, b) for a, b in zip(t1, t2))


# ------------------------------------------------------------------ Trabajo 3
def trabajo3_enso(spark):
    e = spark.read.parquet(os.path.join(CURATED, "ersst")).filter(
        (F.col("fuente") == "ersst_global") & F.col("en_nino34") & F.col("sst").isNotNull())
    w = F.cos(F.radians("lat"))
    serie = (e.groupBy("fecha", "anio", "mes")
             .agg((F.sum(F.col("sst") * w) / F.sum(w)).alias("nino34_sst"), F.count("sst").alias("celdas")))
    # Climatologia movil CPC: anios [B, B+4] usan base [B-15, B+14], B = 5*floor((Y-1)/5)+1,
    # acotada al primer y ultimo periodo de 30 anios completo disponible.
    anio_max_completo = serie.groupBy("anio").count().filter("count = 12").agg(F.max("anio")).first()[0]
    anio_min = serie.agg(F.min("anio")).first()[0]
    tope = anio_max_completo - 29
    serie = serie.withColumn("base_ini", F.least(F.greatest(
        (F.floor((F.col("anio") - 1) / 5) * 5 + 1) - 15, F.lit(anio_min)), F.lit(tope)).cast("int"))
    serie = serie.withColumn("base_fin", F.col("base_ini") + 29)
    ref = serie.select(F.col("anio").alias("r_anio"), F.col("mes").alias("r_mes"),
                       F.col("nino34_sst").alias("r_sst"))
    clim = (serie.select("fecha", "mes", "base_ini", "base_fin")
            .join(ref, (F.col("mes") == F.col("r_mes")) & F.col("r_anio").between(F.col("base_ini"), F.col("base_fin")))
            .groupBy("fecha").agg(F.avg("r_sst").alias("clim_base"), F.count("r_sst").alias("anios_base")))
    s = serie.join(clim, "fecha").withColumn("anomalia", F.col("nino34_sst") - F.col("clim_base"))

    wo = Window.orderBy("fecha")
    w3 = wo.rowsBetween(-1, 1)
    s = (s.withColumn("oni_n", F.count("anomalia").over(w3))
         .withColumn("oni", F.when(F.col("oni_n") == 3, F.avg("anomalia").over(w3)))
         .withColumn("oni", F.round("oni", 2)))
    # Regla de persistencia (gaps & islands): rachas de >= 5 meses sobre/bajo el umbral
    s = s.withColumn("signo", F.when(F.col("oni") >= UMBRAL, 1).when(F.col("oni") <= -UMBRAL, -1).otherwise(0))
    s = s.withColumn("_cambio", F.when(F.lag("signo").over(wo) == F.col("signo"), 0).otherwise(1))
    s = s.withColumn("_racha", F.sum("_cambio").over(wo.rowsBetween(Window.unboundedPreceding, 0)))
    s = s.withColumn("largo_racha", F.count("*").over(Window.partitionBy("_racha")))
    s = s.withColumn("fase", F.when((F.col("signo") == 1) & (F.col("largo_racha") >= PERSISTENCIA), "El Nino")
                     .when((F.col("signo") == -1) & (F.col("largo_racha") >= PERSISTENCIA), "La Nina")
                     .otherwise("Neutral"))
    s = s.withColumn("fase_umbral", F.when(F.col("signo") == 1, "El Nino")
                     .when(F.col("signo") == -1, "La Nina").otherwise("Neutral"))
    meses = ["DJF", "JFM", "FMA", "MAM", "AMJ", "MJJ", "JJA", "JAS", "ASO", "SON", "OND", "NDJ"]
    s = s.withColumn("temporada", F.element_at(F.array(*[F.lit(x) for x in meses]), F.col("mes")))
    s = s.withColumn("decada", (F.floor(F.col("anio") / 10) * 10).cast("int"))
    out = s.select("fecha", "anio", "mes", "decada", "temporada", F.round("nino34_sst", 3).alias("nino34_sst"),
                   F.round("clim_base", 3).alias("clim_base"), "base_ini", "base_fin",
                   F.round("anomalia", 3).alias("anomalia"), "oni", "fase", "fase_umbral", "celdas").orderBy("fecha")
    out.coalesce(1).write.mode("overwrite").parquet(os.path.join(AGG, "enso_nino34"))
    res = spark.read.parquet(os.path.join(AGG, "enso_nino34"))
    return {"meses": res.count(), "meses_con_oni": res.filter(F.col("oni").isNotNull()).count(),
            "por_fase": {r["fase"]: r["count"] for r in res.groupBy("fase").count().collect()},
            "rango": [str(x) for x in res.agg(F.min("fecha"), F.max("fecha")).first()],
            "celdas_nino34_por_mes": list(res.agg(F.min("celdas"), F.max("celdas")).first())}


# ------------------------------------------------------------------ Trabajo 1
def trabajo1_tao(spark):
    tao = spark.read.parquet(os.path.join(CURATED, "tao"))
    cols = ["boya_id", "anio", "mes", "lat", "lon", "celda_ersst"] + VARS_TAO

    def mapear(r):  # MAP: (boya, anio, mes) -> acumuladores por variable + posicion
        return ((r["boya_id"], r["anio"], r["mes"]),
                tuple(acc_nuevo(r[v]) for v in VARS_TAO) + (acc_nuevo(r["lat"]), acc_nuevo(r["lon"])))

    red = tao.select(*cols).rdd.map(mapear).reduceByKey(merge_tuplas)  # REDUCE

    def a_fila(kv):
        (boya, anio, mes), accs = kv
        lat, lon = accs[-2][1], accs[-1][1]
        lat_c = min(max(round(lat / 2) * 2, -88), 88)
        lon_c = (round(lon / 2) * 2) % 360
        lon_c = lon_c - 360 if lon_c >= 180 else lon_c
        d = {"boya_id": boya, "anio": anio, "mes": mes, "lat": lat, "lon": lon, "n_obs": accs[-2][0],
             "celda_ersst": f"{int(lat_c)}_{int(lon_c)}"}
        for v, a in zip(VARS_TAO, accs[:-2]):
            f = acc_final(a)
            for k in ("n", "prom", "desv", "min", "max"):
                d[f"{v}_{k}"] = None if f is None else f[k]
        return Row(**d)

    df = spark.createDataFrame(red.map(a_fila))
    df = (df.withColumn("fecha", F.to_timestamp(F.make_date("anio", "mes", F.lit(1))))
          .withColumn("decada", (F.floor(F.col("anio") / 10) * 10).cast("int")))
    enso = spark.read.parquet(os.path.join(AGG, "enso_nino34")).select("fecha", "fase", "oni")
    df = df.join(enso, "fecha", "left")
    df.coalesce(4).write.mode("overwrite").parquet(os.path.join(AGG, "agg_tao_mensual"))
    res = spark.read.parquet(os.path.join(AGG, "agg_tao_mensual"))
    return {"grupos_boya_mes": res.count(), "boyas": res.select("boya_id").distinct().count(),
            "obs_agregadas": res.agg(F.sum("n_obs")).first()[0]}


# ------------------------------------------------------------------ Trabajo 2
def trabajo2_ersst(spark):
    e = spark.read.parquet(os.path.join(CURATED, "ersst")).filter(F.col("fuente") == "ersst_global")
    enso = spark.read.parquet(os.path.join(AGG, "enso_nino34")).select("fecha", "fase")
    fases = {r["fecha"]: r["fase"] for r in enso.collect()}
    bfases = spark.sparkContext.broadcast(fases)  # map-side join (tabla pequena)

    def mapear(r):
        fase = bfases.value.get(r["fecha"])
        return ((r["celda_id"], fase, r["decada"]),
                (acc_nuevo(r["sst"]), acc_nuevo(r["anomalia"]), acc_nuevo(r["ssta_noaa"]),
                 acc_nuevo(r["lat"]), acc_nuevo(r["lon"])))

    red = (e.select("celda_id", "fecha", "decada", "sst", "anomalia", "ssta_noaa", "lat", "lon").rdd
           .map(mapear).filter(lambda kv: kv[0][1] is not None).reduceByKey(merge_tuplas))

    def a_fila(kv):
        (celda, fase, decada), (s, a, sa, la, lo) = kv
        fs, fa, fsa = acc_final(s), acc_final(a), acc_final(sa)
        return Row(celda_id=celda, fase=fase, periodo=f"{decada}s", decada=decada, lat=la[1], lon=lo[1],
                   n_meses=fs["n"], sst_prom=fs["prom"], sst_desv=fs["desv"], sst_min=fs["min"], sst_max=fs["max"],
                   anom_prom=None if fa is None else fa["prom"], anom_n=None if fa is None else fa["n"],
                   ssta_noaa_prom=None if fsa is None else fsa["prom"])

    df = spark.createDataFrame(red.map(a_fila))
    df.repartition(8).write.mode("overwrite").parquet(os.path.join(AGG, "agg_ersst_fase"))
    res = spark.read.parquet(os.path.join(AGG, "agg_ersst_fase"))
    return {"grupos_celda_fase_periodo": res.count(), "celdas": res.select("celda_id").distinct().count(),
            "meses_celda_agregados": res.agg(F.sum("n_meses")).first()[0]}


def main():
    spark = spark_session("ENSO-MapReduce")
    m = {"generado_utc": ahora_utc()}
    m["trabajo3_enso_nino34"] = trabajo3_enso(spark)
    print("T3", m["trabajo3_enso_nino34"])
    m["trabajo1_agg_tao_mensual"] = trabajo1_tao(spark)
    print("T1", m["trabajo1_agg_tao_mensual"])
    m["trabajo2_agg_ersst_fase"] = trabajo2_ersst(spark)
    print("T2", m["trabajo2_agg_ersst_fase"])
    guardar_json(m, os.path.join(RESULTADOS, "mapreduce_metricas.json"))
    spark.stop()


if __name__ == "__main__":
    main()
