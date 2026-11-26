#!/usr/bin/env sh
# Orquestador del pipeline ENSO (Fase 3). Ejecutar desde el host:
#   docker compose up -d --build
#   docker exec -w /proyecto spark sh run_pipeline.sh [etapa]
# Etapas: descarga | cruda | etl | mapreduce | carga | consultas | calidad | figuras | reporte | todo
set -e
ETAPA="${1:-todo}"
URI_LECTURA="mongodb://mongo1:27017,mongo2:27017,mongo3:27017/enso?replicaSet=rs0&readPreference=secondaryPreferred"
mkdir -p logs reports/results

paso() { echo "=== $1 ($(date -u +%FT%TZ)) ==="; }

[ "$ETAPA" = descarga ] && { paso "T1 descarga ERSST v5 NCEI"; python src/ingesta/descargar_ersst.py; }
case "$ETAPA" in cruda|todo)     paso "T1-T2 zona cruda + manifiesto + volumen"; python src/ingesta/zona_cruda.py;; esac
case "$ETAPA" in etl|todo)       paso "T3 ETL Spark E1-E7"; python src/etl/etl_spark.py;; esac
case "$ETAPA" in mapreduce|todo) paso "T4 MapReduce E8"; python src/mapreduce/trabajos.py;; esac
case "$ETAPA" in carga|todo)     paso "T5 carga MongoDB E9"; python src/mongo/cargar_mongo.py;; esac
case "$ETAPA" in consultas|todo) paso "T6 consultas Q1-Q6 (mongosh corre en el contenedor mongo1)"
  echo "Desde el host: docker exec mongo1 mongosh --quiet \"$URI_LECTURA\" /consultas/consultas.js > reports/results/consultas.json";;
esac
case "$ETAPA" in calidad|todo)   paso "T7 controles de calidad"; python src/quality/controles.py;; esac
case "$ETAPA" in figuras|todo)   paso "T8 figuras"; python src/reportes/figuras.py;; esac
case "$ETAPA" in reporte|todo)   paso "T8 reporte"; python src/reportes/reporte.py;; esac
