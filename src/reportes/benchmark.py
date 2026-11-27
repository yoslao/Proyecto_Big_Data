"""
Recorrido completo: SST media por decada sobre ERSST global (zona curada vs MongoDB).
Misma pregunta en ambos motores; se mide el tiempo real de pared y se verifica que los resultados coinciden.
Salida: reports/results/benchmark.json
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import CURATED, MONGO_DB, MONGO_URI, RESULTADOS, ahora_utc, guardar_json, spark_session  # noqa: E402


def main():
    from pymongo import MongoClient, ReadPreference
    from pyspark.sql import functions as F

    res = {"generado_utc": ahora_utc(), "consulta": "SST media por decada, fuente ersst_global (1980-2026)"}
    c = MongoClient(MONGO_URI)
    col = c[MONGO_DB].get_collection("sst_ersst", read_preference=ReadPreference.SECONDARY_PREFERRED)
    pipe = [{"$match": {"meta.fuente": "ersst_global"}},
            {"$group": {"_id": {"$multiply": [{"$floor": {"$divide": [{"$year": "$fecha"}, 10]}}, 10]},
                        "sst": {"$avg": "$sst"}, "n": {"$sum": 1}}},
            {"$sort": {"_id": 1}}]
    tiempos_m = []
    for _ in range(2):
        t = time.perf_counter()
        rm = list(col.aggregate(pipe, allowDiskUse=True))
        tiempos_m.append(round(time.perf_counter() - t, 2))
    res["mongodb_s"] = tiempos_m

    spark = spark_session("ENSO-benchmark")
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.parquet(os.path.join(CURATED, "ersst")).filter(F.col("fuente") == "ersst_global")
    q = lambda d: (d.groupBy("decada").agg(F.avg("sst").alias("sst"), F.count("sst").alias("n"))  # noqa: E731
                   .orderBy("decada").collect())
    t = time.perf_counter(); rs = q(df); t1 = round(time.perf_counter() - t, 2)
    cache = df.select("decada", "sst").cache(); cache.count()
    t = time.perf_counter(); rs2 = q(cache); t2 = round(time.perf_counter() - t, 2)
    res["spark_parquet_s"] = t1
    res["spark_cache_s"] = t2
    res["filas"] = sum(r["n"] for r in rs)
    res["resultado"] = [{"decada": int(a["decada"]), "sst_spark": round(a["sst"], 4), "sst_mongo": round(b["sst"], 4),
                         "n_spark": a["n"], "n_mongo": b["n"]} for a, b in zip(rs, rm)]
    res["coinciden"] = all(abs(x["sst_spark"] - x["sst_mongo"]) < 1e-3 and x["n_spark"] == x["n_mongo"]
                           for x in res["resultado"])
    res["mongo_vs_spark_parquet"] = round(min(tiempos_m) / t1, 2)
    res["mongo_vs_spark_cache"] = round(min(tiempos_m) / t2, 2) if t2 else None
    guardar_json(res, os.path.join(RESULTADOS, "benchmark.json"))
    import json
    print(json.dumps(res, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
