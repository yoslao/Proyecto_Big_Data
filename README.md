# Big Data aplicado al análisis de los fenómenos El Niño y La Niña — Fase 3 (implementación)

Implementación del diseño aprobado en la Fase 2 (documento IEEE v2.0): un pipeline **por lotes** que integra dos fuentes
heterogéneas para analizar el fenómeno ENSO (fases El Niño / La Niña / Neutral).

| Fuente | Formato | Cobertura |
|---|---|---|
| Boyas TAO/TRITON (`elnino.csv`) | CSV diario | 1980–1998, Pacífico tropical |
| NOAA ERSST v5, extractos Kaggle (`ERSST_Brazil.csv`, `ERSST_South_America.csv`) | CSV mensual | 1854–presente, regional |
| NOAA ERSST v5 global (NCEI, `ersst.v5.YYYYMM.nc`) | NetCDF mensual 2°×2° | 1980-01 – 2026-10, global (562 archivos) |

Volumen y resultados medidos: ver [`reports/REPORTE_FASE3.md`](reports/REPORTE_FASE3.md).

## Arquitectura

```
datasets_subidos/ (CSV)  ─┐
NOAA NCEI (NetCDF) ──────┼─► data/raw/  (zona cruda inmutable, SHA-256, manifiesto lotes_ingesta)
                          │
                          ▼
                Apache Spark (PySpark 3.5)  ETL E1–E7  ─► data/curated/  (Parquet, particionado fuente/año)
                          │  E8 MapReduce (Trabajos 1–3) ─► data/aggregated/
                          ▼  E9 carga (foreachPartition, w:majority)
                MongoDB 7.0 replica set (3 nodos) — 6 colecciones (2 time-series)
                          │
                          ▼
                Consultas Q1–Q6 (mongosh, readPreference secondaryPreferred) · Controles C1–C11 · Figuras
```

## Ejecución

Requisitos: Docker Desktop (≥ 8 GB asignados).

```bash
docker compose up -d --build                                    # mongo1..3 (rs0) + spark
docker exec -w /proyecto spark sh run_pipeline.sh descarga      # T1: descarga ERSST v5 de NCEI 1980-01 en adelante
# Copiar elnino.csv, ERSST_Brazil.csv y ERSST_South_America.csv en datasets_subidos/
docker exec -w /proyecto spark sh run_pipeline.sh cruda         # T1-T2: zona cruda, SHA-256, volumen
docker exec -w /proyecto spark sh run_pipeline.sh etl           # T3: ETL Spark E1-E7
docker exec -w /proyecto spark sh run_pipeline.sh mapreduce     # T4: Trabajos 1-3
docker exec -w /proyecto spark sh run_pipeline.sh carga         # T5: carga MongoDB
docker exec mongo1 mongosh --quiet \
  "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/enso?replicaSet=rs0&readPreference=secondaryPreferred" \
  /consultas/consultas.js > reports/results/consultas.json      # T6: Q1-Q6
docker exec -w /proyecto spark sh run_pipeline.sh calidad       # T7: controles C1-C11
docker exec -w /proyecto spark sh run_pipeline.sh figuras       # T8: figuras
docker exec -w /proyecto spark sh run_pipeline.sh reporte       # T8: reporte
```

## Estructura

| Ruta | Contenido |
|---|---|
| `src/ingesta/descargar_ersst.py` | Descarga en lote con reintentos desde NOAA NCEI |
| `src/ingesta/zona_cruda.py` | Copia inmutable a `data/raw/`, SHA-256, conteos reales, verificación 100–500 MB |
| `src/etl/etl_spark.py` | ETL Spark, etapas E1–E7 (Tabla 15) |
| `src/mapreduce/trabajos.py` | Trabajos 1–3 (Tabla 16): `map`/`reduceByKey` y funciones de ventana |
| `src/mongo/cargar_mongo.py` | Esquema (6 colecciones, índices 2dsphere) y carga idempotente (E9) |
| `src/mongo/consultas.js` | Consultas analíticas Q1–Q6 |
| `src/quality/controles.py` | Controles de calidad C1–C11 (Tabla 17) |
| `src/reportes/` | Figuras de validación y reporte final |
| `docker-compose.yml`, `docker/` | Replica set MongoDB + imagen Spark |

## Reglas de diseño implementadas

- Renombrado documentado (`Zonal Winds → viento_zonal`, …); año TAO = `Year + 1900`, verificado contra `Date`.
- Rangos físicos: viento (−50, 50), humedad (0, 100), temp. aire (−10, 45), SST (−2, 40). Fuera de rango → nulo
  (la fila se conserva) y el nombre del campo se registra en `fuera_rango`.
- **Sin imputación:** un campo ausente se omite del documento y su nombre se registra en `faltantes`.
- Longitud ERSST 0–360° → −180–180°, conservando `origen.lon_original`.
- `obs_id` = SHA-256 de la clave natural (fuente | fecha | lat | lon), con conteo antes/después de deduplicar.
- Carga con write/read concern `majority` (consistencia); consultas históricas desde secundarios (disponibilidad).
- Reprocesar un lote borra por `meta.lote_id` y vuelve a insertar (idempotente).

## Decisiones de implementación y desviaciones (justificadas)

El motor (Apache Spark), el formato curado (Parquet), el modelo NoSQL (MongoDB documental) y el enfoque por lotes
se mantienen sin cambios respecto al diseño (Tablas 8 y 11). Las decisiones siguientes son de implementación:

1. **Ejecución en contenedores Docker.** Spark corre en modo `local[*]` dentro de un contenedor (Java 17,
   Python 3.11): el host Windows no dispone de `winutils`/Hadoop nativo para escribir Parquet. No cambia el
   motor ni la arquitectura.
2. **Validador `$jsonSchema` en colecciones time-series.** MongoDB 7.0 no admite `validator` en colecciones
   time-series (error 72). En `obs_tao` y `sst_ersst` el mismo esquema se verifica por consulta en el control C3;
   las otras 4 colecciones tienen validador estricto.
3. **Lote de carga anual para ERSST global** (`ersst_global:YYYY`, 12 NetCDF). Un lote por archivo mensual
   generaría un bucket time-series por medición (~23 M buckets). Cada lote conserva la lista de sus archivos
   con SHA-256, URL y fecha de descarga.
4. **Identificador de boya = fondeo nominal TAO/TRITON más cercano.** Redondear la posición al grado entero
   fragmentaba boyas a la deriva en 219 identificadores; el ajuste a la grilla nominal da 67 fondeos. La posición
   observada se conserva y se añade la distancia al fondeo nominal.
5. **Lectura NetCDF distribuida.** Spark no lee NetCDF de forma nativa: la etapa E1 reparte la lista de archivos
   entre los executors (`parallelize` + `flatMap` con netCDF4).
6. **Parquet con `TIMESTAMP_MICROS`.** Formato ISO de marca temporal (el INT96 heredado no representa fechas
   anteriores a 1900 sin ambigüedad de calendario; los extractos Kaggle comienzan en 1854).
7. **Anomalía SST** respecto a la climatología mensual por celda 1991–2020; el ONI usa la climatología móvil de
   30 años en bloques de 5 años (metodología NOAA CPC) y se valida contra el ONI oficial.
8. **Alcance temporal de ERSST global: 1980-01 a 2026-10** (decisión del equipo por espacio en disco). Con la
   serie completa 1854–2026 la réplica MongoDB de 3 nodos en un solo equipo superaba la capacidad disponible.
   Se descartaron otros recortes medidos: 2020–2026 dejaba el volumen en 95.20 MB (< 100 MB) e impedía calcular
   el ONI (requiere climatología de 30 años) y cruzar con TAO (1980–1998). El rango 1980–2026 mantiene el volumen
   en el intervalo exigido, cubre todo el periodo TAO y permite el ONI. El oplog se limita a 2 GB por nodo.
