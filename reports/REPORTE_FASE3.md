# Reporte Fase 3 — Implementación del pipeline Big Data ENSO

_Generado automáticamente: 2026-11-26T19:19:16.030550+00:00_. Todas las cifras provienen de los archivos JSON en `reports/results/`, producidos por la ejecución real.

## 1. Resumen ejecutivo

- **Volumen (requisito 100–500 MB):** 164.734 MB medidos en 565 archivos fuente sin procesar → **CUMPLE**.
- **Integración de fuentes heterogéneas:** 178 080 observaciones diarias TAO (67 boyas) y 8 122 728 celdas-mes ERSST curadas en Parquet.
- **Índice ENSO:** 562 meses de Niño 3.4 (1980-01 a 2026-10); fases: El Nino 146 meses, La Nina 145 meses, Neutral 271 meses. Validado contra el ONI oficial NOAA CPC: r = 0.9946, concordancia de fase 95.9%.
- **MongoDB (replica set 3 nodos):** 8 472 175 documentos en 6 colecciones, carga idempotente con write/read concern `majority`; consultas históricas sobre secundarios.
- **Calidad:** 11/11 controles PASAN.


**Alineación con los objetivos específicos (Sección II) y la propuesta de resultados (Sección V / Tabla 6):**

| Objetivo / resultado propuesto | Evidencia de la Fase 3 |
|---|---|
| Integrar fuentes heterogéneas (TAO diario + ERSST mensual) | 178 080 obs. TAO + 8 122 728 celdas-mes ERSST en un esquema curado común (Parquet) |
| Procesamiento distribuido por lotes (Spark) | ETL E1–E7, 3 trabajos MapReduce/ventana (E8), carga E9 |
| Modelo NoSQL documental con alta disponibilidad | MongoDB replica set 3 nodos, 6 colecciones, 8 472 175 documentos; reproceso idempotente verificado (tao:elnino, ersst_global:1997) |
| Identificar y caracterizar las fases ENSO | ONI 1980-01–2026-10 validado contra NOAA CPC (r = 0.9946) |
| Calidad y trazabilidad de datos | 11/11 controles (Tabla 17) superados; SHA-256 por archivo |

## Hallazgos principales

- **El Niño 1997-98 in situ (Q1, boya 0N110W):** SST de 23.49 °C (1997-01) a 29.63 °C (1998-03); viento zonal de -3.07 a 1.86 m/s (debilitamiento de los alisios del este).
- **Boya vs reconstrucción (Q2):** 17 meses emparejados; diferencia media boya − ERSST +0.24 °C (rango -0.34 a +1.15).
- **Costa de Perú (Q3, $geoWithin):** anomalía media de SST por fase: El Nino +1.035 °C (máx +6.46); Neutral -0.120 °C (máx +6.52); La Nina -0.623 °C (máx +1.72).
- **Variables TAO por fase (Q5):** sst El Niño 28.271 vs La Niña 26.63; temp_aire El Niño 27.386 vs La Niña 25.937; viento_zonal El Niño -2.558 vs La Niña -4.247.
- **ersst_kaggle_brazil vs ERSST global (C9):** r = 0.999998; idénticos hasta 2017-12 (61 425 filas); desde entonces 12 251 filas difieren > 0.001 °C (|dif| máx 0.239 °C): el extracto Kaggle es la misma fuente ERSST v5, tomada antes de revisiones posteriores de NOAA a los meses recientes.
- **ersst_kaggle_south_america vs ERSST global (C9):** r = 0.999999; idénticos hasta 2017-12 (368 095 filas); desde entonces 74 019 filas difieren > 0.001 °C (|dif| máx 0.704 °C): el extracto Kaggle es la misma fuente ERSST v5, tomada antes de revisiones posteriores de NOAA a los meses recientes.
- **ONI propio vs NOAA CPC (C10):** r = 0.9946, |dif| media 0.078 °C, concordancia de fase 95.9% en 560 meses (1980-02 a 2026-09).

## 2. Volumen real verificado

**Metodología.** Suma de os.path.getsize() de cada archivo copiado a data/raw/ (bytes reales en disco del contenido, verificado por SHA-256 igual al origen). MB = 10^6 bytes (SI); MiB = 2^20 bytes se reporta como referencia. Filas CSV contadas con csv.reader (sin encabezado); celdas oceanicas NetCDF = celdas de la variable sst sin _FillValue (mascara netCDF4).

| Zona | Archivos | Bytes | MB | MiB | Filas / celdas oceánicas | Celdas de relleno descartadas |
|---|---|---|---|---|---|---|
| tao | 1 | 10 068 291 | 10.0680 | 9.6020 | 178 080 | 0 |
| ersst_kaggle | 2 | 71 337 479 | 71.3370 | 68.0330 | 1 947 472 | 0 |
| ersst_global | 562 | 83 327 826 | 83.3280 | 79.4680 | 6 175 256 | 2 827 984 |
| **TOTAL** | 565 | 164 733 596 | 164.7340 | 157.1020 |  |  |


Rango requerido [100, 500] MB → cumple: **sí**. Manifiesto por archivo (SHA-256, tamaño, URL, fecha de descarga): `data/raw/_manifiesto_lotes_ingesta.json` y colección `lotes_ingesta`.

![volumen](figures/F1_volumen_por_zona.png)

## 3. ETL Spark (Tabla 15, E1–E7)

### TAO
```json
{
 "E1_lectura": {
  "archivos": [
   "elnino.csv"
  ],
  "filas": 178080,
  "columnas": [
   "Observation",
   "Year",
   "Month",
   "Day",
   "Date",
   "Latitude",
   "Longitude",
   "Zonal Winds",
   "Meridional Winds",
   "Humidity",
   "Air Temp",
   "Sea Surface Temp",
   "archivo"
  ]
 },
 "E2_tipos": {
  "fallos_conversion": {
   "obs_original": 0,
   "anio_2d": 0,
   "mes_original": 0,
   "dia_original": 0,
   "fecha_original": 0,
   "lat": 0,
   "lon": 0,
   "viento_zonal": 0,
   "viento_meridional": 0,
   "humedad": 0,
   "temp_aire": 0,
   "sst": 0
  },
  "ausentes_en_origen": {
   "obs_original": 0,
   "anio_2d": 0,
   "mes_original": 0,
   "dia_original": 0,
   "fecha_original": 0,
   "lat": 0,
   "lon": 0,
   "viento_zonal": 25163,
   "viento_meridional": 25162,
   "humedad": 65761,
   "temp_aire": 18237,
   "sst": 17007
  }
 },
 "E3_normalizacion": {
  "fechas_invalidas": 0,
  "fechas_inconsistentes_vs_Date": 0,
  "ubicaciones_invalidas": 0,
  "rango_fechas": [
   "1980-03-07 00:00:00",
   "1998-06-23 00:00:00"
  ]
 },
 "E4_calidad": {
  "fuera_rango_a_nulo": {
   "viento_zonal": 0,
   "viento_meridional": 0,
   "humedad": 0,
   "temp_aire": 0,
   "sst": 0
  },
  "nulos_tras_calidad": {
   "viento_zonal": 25163,
   "viento_meridional": 25162,
   "humedad": 65761,
   "temp_aire": 18237,
   "sst": 17007
  }
 },
 "E5_dedup": {
  "filas_antes": 178080,
  "obs_id_distintos": 178080,
  "filas_despues": 178080,
  "duplicados_eliminados": 0,
  "verificacion": true
 },
 "E7_escritura": {
  "ruta": "data/curated/tao",
  "filas_escritas": 178080,
  "particiones_anio": 19,
  "boyas": 67,
  "obs_fuera_posicion_nominal": 7421
 }
}
```

### ERSST
```json
{
 "E1_lectura_global": {
  "archivos": 562,
  "celdas_oceanicas_leidas": 6175256,
  "celdas_oceanicas_manifiesto": 6175256,
  "concilia": true
 },
 "E1_lectura_kaggle": {
  "archivos": [
   "ERSST_Brazil.csv",
   "ERSST_South_America.csv"
  ],
  "columnas": [
   "time",
   "lat",
   "lon",
   "sst",
   "archivo"
  ],
  "filas": 1947472
 },
 "E2_tipos_kaggle": {
  "fallos_conversion": {
   "lat": 0,
   "lon": 0,
   "sst": 0
  },
  "sst_ausente_en_origen": 0,
  "filas_sin_fecha": 0,
  "filas_relleno_descartadas": 0
 },
 "E3_normalizacion": {
  "rango_lon_original_por_fuente": {
   "ersst_global": [
    0.0,
    358.0
   ],
   "ersst_kaggle_brazil": [
    286.0,
    326.0
   ],
   "ersst_kaggle_south_america": [
    270.0,
    330.0
   ]
  },
  "fechas_inconsistentes": 0,
  "ubicaciones_invalidas": 0,
  "rango_lon_normalizado": [
   -180.0,
   178.0
  ]
 },
 "E4_calidad": {
  "sst_fuera_rango_a_nulo": 0
 },
 "E5_dedup": {
  "filas_antes": 8122728,
  "obs_id_distintos": 8122728,
  "filas_despues": 8122728,
  "duplicados_eliminados": 0,
  "verificacion": true
 },
 "E7_escritura": {
  "ruta": "data/curated/ersst",
  "filas_por_fuente": {
   "ersst_global": 6175256,
   "ersst_kaggle_south_america": 1668967,
   "ersst_kaggle_brazil": 278505
  },
  "filas_escritas": 8122728,
  "particiones_fuente_anio": 391
 }
}
```

## 4. Trabajos MapReduce sobre Spark (Tabla 16, E8)

| Trabajo | Resultado |
|---|---|
| trabajo3_enso_nino34 | {"meses": 562, "meses_con_oni": 560, "por_fase": {"Neutral": 271, "La Nina": 145, "El Nino": 146}, "rango": ["1980-01-01 00:00:00", "2026-10-01 00:00:00"], "celdas_nino34_por_mes": [130, 130]} |
| trabajo1_agg_tao_mensual | {"grupos_boya_mes": 5932, "boyas": 67, "obs_agregadas": 178080} |
| trabajo2_agg_ersst_fase | {"grupos_celda_fase_periodo": 164820, "celdas": 10988, "meses_celda_agregados": 6175256} |


![ONI](figures/F4_oni_serie.png)

## 5. Carga MongoDB (E9)

Write concern: `majority (j:true)`; read concern: `majority`.


| Colección | Lotes | Docs esperados | Docs en Mongo | Borrados previos (idempotencia) | Segundos | Docs/s |
|---|---|---|---|---|---|---|
| lotes_ingesta |  |  | 53 |  |  |  |
| enso_nino34 | 1 | 562 | 562 | 0 | 1.9000 | 291.4000 |
| agg_tao_mensual | 1 | 5 932 | 5 932 | 0 | 1.1000 | 5 619.2000 |
| agg_ersst_fase | 1 | 164 820 | 164 820 | 0 | 5.6000 | 29 664.5000 |
| obs_tao | 1 | 178 080 | 178 080 | 178 080 | 156.8000 | 1 136.0000 |
| sst_ersst | 49 | 8 122 728 | 8 122 728 | 4 340 448 | 3 342.2000 | 2 430.4000 |


**Prueba de idempotencia:** `{"obs_tao": {"lotes": 1, "docs_esperados": 178080, "docs_en_mongo": 178080, "borrados_previos": 178080, "lotes_con_diferencia": {}, "segundos": 33.1, "docs_por_segundo": 5386.7}, "sst_ersst": {"lotes": 1, "docs_esperados": 131856, "docs_en_mongo": 131856, "borrados_previos": 131856, "lotes_con_diferencia": {}, "segundos": 47.8, "docs_por_segundo": 2757.3}, "lotes_reprocesados": ["tao:elnino", "ersst_global:1997"], "total_docs_despues": {"obs_tao": 178080, "sst_ersst": 8122728}}`

## 6. Consultas analíticas Q1–Q6

Ejecutadas en mongosh con readPreference `secondaryPreferred` (primario: mongo1:27017).

### Q1 — Serie temporal mensual de la boya 0N110W (1997-1998)
Colección `obs_tao`, 42 ms, servida por `mongo2:27017`, 17 filas.

| dias | dias_sin_sst | mes | sst | temp_aire | viento_zonal | humedad |
|---|---|---|---|---|---|---|
| 31 | 0 | 1997-01 | 23.4900 | 23.0400 | -3.0700 | 84 |
| 28 | 0 | 1997-02 | 24.8300 | 24.2000 | -3.2100 | 86.8000 |
| 31 | 0 | 1997-03 | 26.6800 | 25.9900 | -1.5500 | 84 |
| 30 | 0 | 1997-04 | 26.7300 | 26.1800 | -1.9400 | 83.9000 |
| 31 | 0 | 1997-05 | 27.4600 | 26.9800 | None | 83 |
| 30 | 0 | 1997-06 | 27.1300 | 26.7300 | None | 79.2000 |
| 31 | 0 | 1997-07 | 27.4600 | 26.9200 | None | 79.7000 |
| 31 | 1 | 1997-08 | 27.1200 | 26.4400 | -4.9900 | 81.6000 |
| 30 | 0 | 1997-09 | 27.2900 | 26.5500 | -4.7800 | 79.9000 |
| 31 | 0 | 1997-10 | 27.7300 | 26.8900 | -5.1600 | 80 |
| 30 | 1 | 1997-11 | 28.1100 | 27.2100 | -3.7300 | 79.5000 |
| 31 | 0 | 1997-12 | 28.5800 | 27.0900 | -3.0300 | 85.7000 |
| 31 | 0 | 1998-01 | 28.9300 | 27.6000 | -2.5500 | 88.2000 |
| 28 | 0 | 1998-02 | 29.2900 | None | 0.0700 | 89.2000 |
| 31 | 2 | 1998-03 | 29.6300 | 28.3300 | 0.4300 | 84.6000 |
| 30 | 0 | 1998-04 | 29.5600 | 28.6100 | 1.8600 | 84.1000 |
| 3 | 0 | 1998-05 | 29.5800 | 28.6200 | 0.0700 | 83.6000 |


### Q2 — Boya 0N110W vs celda ERSST 2x2 correspondiente (1997-1998)
Colección `agg_tao_mensual`, 24319 ms, servida por `mongo3:27017`, 17 filas.

| fase | mes | celda | sst_boya | sst_ersst | diferencia | anomalia_ersst |
|---|---|---|---|---|---|---|
| Neutral | 1997-01 | 0_-110 | 23.4900 | 23.5700 | -0.0800 | -1 |
| Neutral | 1997-02 | 0_-110 | 24.8300 | 25.1200 | -0.2900 | -0.7200 |
| Neutral | 1997-03 | 0_-110 | 26.6800 | 26.5000 | 0.1900 | -0.3000 |
| Neutral | 1997-04 | 0_-110 | 26.7300 | 26.9400 | -0.2100 | -0.1100 |
| El Nino | 1997-05 | 0_-110 | 27.4600 | 27.1300 | 0.3200 | 0.8000 |
| El Nino | 1997-06 | 0_-110 | 27.1400 | 27.4800 | -0.3400 | 1.9500 |
| El Nino | 1997-07 | 0_-110 | 27.4600 | 27.1200 | 0.3400 | 2.6700 |
| El Nino | 1997-08 | 0_-110 | 27.1200 | 26.9300 | 0.2000 | 3.4500 |
| El Nino | 1997-09 | 0_-110 | 27.2900 | 26.9600 | 0.3400 | 3.7700 |
| El Nino | 1997-10 | 0_-110 | 27.7300 | 27.4100 | 0.3200 | 4.1000 |
| El Nino | 1997-11 | 0_-110 | 28.1100 | 27.7600 | 0.3500 | 4.2600 |
| El Nino | 1997-12 | 0_-110 | 28.5800 | 28.1600 | 0.4200 | 4.4300 |
| El Nino | 1998-01 | 0_-110 | 28.9300 | 28.4700 | 0.4700 | 3.8900 |
| El Nino | 1998-02 | 0_-110 | 29.2900 | 28.9000 | 0.4000 | 3.0500 |
| El Nino | 1998-03 | 0_-110 | 29.6300 | 29.1900 | 0.4400 | 2.3900 |
| El Nino | 1998-04 | 0_-110 | 29.5600 | 29.4300 | 0.1300 | 2.3800 |
| Neutral | 1998-05 | 0_-110 | 29.5800 | 28.4300 | 1.1500 | 2.0900 |


### Q3 — Costa de Peru ($geoWithin): anomalia SST por fase ENSO, 1980-2026
Colección `sst_ersst`, 9531 ms, servida por `mongo3:27017`, 3 filas.

| fase | n_celda_mes | celdas | sst_prom | anomalia_prom | anomalia_max | anomalia_min |
|---|---|---|---|---|---|---|
| El Nino | 3 066 | 21 | 21.5400 | 1.0350 | 6.4600 | -1.9300 |
| Neutral | 5 691 | 21 | 20.3100 | -0.1200 | 6.5200 | -2.9600 |
| La Nina | 3 045 | 21 | 19.9100 | -0.6230 | 1.7200 | -2.9200 |


### Q4 — Meses por fase ENSO y decada (ONI, regla de 5 temporadas)
Colección `enso_nino34`, 23 ms, servida por `mongo2:27017`, 5 filas.

| oni_max | oni_min | decada | meses |
|---|---|---|---|
| 2.1700 | -1.9800 | 1 980 | {"El Nino": 31, "Neutral": 55, "La Nina": 33} |
| 2.4000 | -1.6600 | 1 990 | {"El Nino": 32, "Neutral": 62, "La Nina": 26} |
| 1.5600 | -1.6600 | 2 000 | {"La Nina": 36, "Neutral": 58, "El Nino": 26} |
| 2.7500 | -1.6400 | 2 010 | {"Neutral": 61, "La Nina": 24, "El Nino": 35} |
| 2.9200 | -1.2000 | 2 020 | {"La Nina": 26, "Neutral": 33, "El Nino": 22} |


### Q5 — Variables TAO por fase ENSO (1980-1998, ponderado por n)
Colección `agg_tao_mensual`, 55 ms, servida por `mongo3:27017`, 3 filas.

| boya_meses | fase | sst | n_sst | temp_aire | n_temp_aire | viento_zonal | n_viento_zonal | viento_meridional | n_viento_meridional | humedad | n_humedad |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 852 | El Nino | 28.2710 | 50 408 | 27.3860 | 50 415 | -2.5580 | 47 870 | 0.1650 | 47 870 | 80.9820 | 36 786 |
| 833 | La Nina | 26.6300 | 21 936 | 25.9370 | 21 667 | -4.2470 | 21 091 | 0.3860 | 21 092 | 81.2570 | 12 236 |
| 3 247 | Neutral | 27.6680 | 88 729 | 26.8360 | 87 761 | -3.4940 | 83 956 | 0.2640 | 83 956 | 81.3810 | 63 297 |


### Q6 — Vista aplanada v_tao_enso_plano (muestra: boya 0N110W, 1997)
Colección `v_tao_enso_plano`, 13 ms, servida por `mongo2:27017`, 12 filas.

| boya_id | fecha | n_obs | fase | oni | lon | lat | sst | temp_aire | viento_zonal | humedad |
|---|---|---|---|---|---|---|---|---|---|---|
| 0N110W | {"$date": "1997-01-01T00:00:00Z"} | 31 | Neutral | -0.5000 | -110.0168 | 0.0771 | 23.4945 | 23.0377 | -3.0677 | 84.0258 |
| 0N110W | {"$date": "1997-02-01T00:00:00Z"} | 28 | Neutral | -0.3600 | -110.0021 | 0.0657 | 24.8289 | 24.1967 | -3.2111 | 86.7667 |
| 0N110W | {"$date": "1997-03-01T00:00:00Z"} | 31 | Neutral | -0.1000 | -109.9739 | 0.0065 | 26.6829 | 25.9919 | -1.5548 | 84.0419 |
| 0N110W | {"$date": "1997-04-01T00:00:00Z"} | 30 | Neutral | 0.2800 | -109.9627 | -0.0300 | 26.7283 | 26.1813 | -1.9429 | 83.8533 |
| 0N110W | {"$date": "1997-05-01T00:00:00Z"} | 31 | El Nino | 0.7500 | -109.9294 | -0.0665 | 27.4577 | 26.9771 |  | 83.0323 |
| 0N110W | {"$date": "1997-06-01T00:00:00Z"} | 30 | El Nino | 1.2200 | -109.9277 | -0.0673 | 27.1350 | 26.7347 |  | 79.1700 |
| 0N110W | {"$date": "1997-07-01T00:00:00Z"} | 31 | El Nino | 1.6000 | -109.9335 | -0.0658 | 27.4606 | 26.9219 |  | 79.7194 |
| 0N110W | {"$date": "1997-08-01T00:00:00Z"} | 31 | El Nino | 1.9000 | -109.9600 | -0.0265 | 27.1250 | 26.4433 | -4.9917 | 81.6200 |
| 0N110W | {"$date": "1997-09-01T00:00:00Z"} | 30 | El Nino | 2.1400 | -109.9790 | 0.0287 | 27.2913 | 26.5533 | -4.7767 | 79.8900 |
| 0N110W | {"$date": "1997-10-01T00:00:00Z"} | 31 | El Nino | 2.3300 | -109.9826 | 0.0268 | 27.7300 | 26.8935 | -5.1645 | 79.9581 |
| 0N110W | {"$date": "1997-11-01T00:00:00Z"} | 30 | El Nino | 2.4000 | -109.9793 | 0.0297 | 28.1079 | 27.2134 | -3.7276 | 79.4793 |
| 0N110W | {"$date": "1997-12-01T00:00:00Z"} | 31 | El Nino | 2.3900 | -109.9874 | 0.0271 | 28.5771 | 27.0945 | -3.0323 | 85.6806 |


![Q2](figures/F6_boya_vs_ersst.png)

## 7. Controles de calidad (Tabla 17)

| ID | Control | Criterio | Estado |
|---|---|---|---|
| C1 | Integridad SHA-256 | SHA-256 recalculado de cada archivo en raw/ = manifiesto = lotes_ingesta | **PASA** |
| C2 | Conciliacion de filas | fuente = curada + rechazadas + duplicados; curada = MongoDB (por fuente y lote) | **PASA** |
| C3 | Esquema y tipos | tipos Parquet esperados y 0 documentos que violan el $jsonSchema documentado | **PASA** |
| C4 | Fechas | 0 nulas, 0 inconsistentes con Date/archivo, TAO en 1980-1998, ERSST global desde 1980-01 y Kaggle desde 1854-01, UTC | **PASA** |
| C5 | Ubicaciones | lat/lon en rango, lon -180..180 congruente con lon_original (mod 360), GeoJSON valido | **PASA** |
| C6 | Completitud / ausentes | faltantes == campos nulos (Parquet y Mongo); 0 nulos explicitos; sin ceros ni cadenas vacias introducidos (ceros curada <= ceros origen) | **PASA** |
| C7 | Duplicados | obs_id (SHA-256 de clave natural) unico en curada y MongoDB | **PASA** |
| C8 | Rangos fisicos | 0 valores fuera de viento(-50,50), humedad(0,100), temp_aire(-10,45), sst(-2,40) | **PASA** |
| C9 | Coherencia Kaggle vs global | en el periodo comun, >=99% de filas Kaggle emparejan con ERSST global (misma celda/mes) y correlacion > 0.99 -> misma fuente | **PASA** |
| C10 | Coherencia de agregados | MapReduce = groupBy independiente (|dif|<1e-6); Mongo = Parquet; ONI propio vs ONI oficial NOAA CPC: correlacion > 0.98 | **PASA** |
| C11 | Trazabilidad | todo meta.lote_id existe en lotes_ingesta; origen.archivo pertenece al lote; muestra TAO coincide con su fila cruda | **PASA** |


Detalle completo: `reports/results/controles_calidad.json`.

![C9 dispersión](figures/F2_kaggle_vs_global_dispersion.png)

![C9 serie](figures/F3_kaggle_vs_global_serie.png)

![C10 ONI](figures/F5_oni_vs_cpc.png)
