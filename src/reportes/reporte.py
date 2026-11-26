"""
Fase 3 - Tarea 8: Genera reports/REPORTE_FASE3.md exclusivamente a partir de los JSON
producidos por cada etapa (ningun numero se escribe a mano).
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from comun import REPORTES, RESULTADOS, ahora_utc, cargar_json  # noqa: E402


def J(n):
    p = os.path.join(RESULTADOS, n)
    return cargar_json(p) if os.path.exists(p) else None


def fmt(x):
    if isinstance(x, bool):
        return "sí" if x else "no"
    if isinstance(x, int):
        return f"{x:,}".replace(",", " ")
    if isinstance(x, float):
        return f"{x:,.4f}".replace(",", " ")
    return str(x)


def tabla(cab, filas):
    s = "| " + " | ".join(cab) + " |\n|" + "---|" * len(cab) + "\n"
    for f in filas:
        s += "| " + " | ".join(fmt(x) for x in f) + " |\n"
    return s


def main():
    vol, etl, mr, carga, q, qc = (J("volumen.json"), J("etl_metricas.json"), J("mapreduce_metricas.json"),
                                  J("carga_mongo.json"), J("consultas.json"), J("controles_calidad.json"))
    L = [f"# Reporte Fase 3 — Implementación del pipeline Big Data ENSO\n\n_Generado automáticamente: {ahora_utc()}_. "
         "Todas las cifras provienen de los archivos JSON en `reports/results/`, producidos por la ejecución real.\n"]

    # ---------------- resumen ejecutivo
    if all([vol, etl, mr, carga, qc]):
        t3 = mr["trabajo3_enso_nino34"]
        oni = next(c for c in qc["controles"] if c["id"] == "C10")["resultado"]["oni_vs_noaa_cpc"]
        pasa = sum(1 for v in qc["resumen"].values() if v == "PASA")
        docs = sum(v.get("docs_en_mongo", v.get("documentos", 0)) for v in carga["colecciones"].values())
        L.append("## 1. Resumen ejecutivo\n")
        L.append(
            f"- **Volumen (requisito 100–500 MB):** {vol['total_MB']:.3f} MB medidos en {fmt(vol['total_archivos'])} "
            f"archivos fuente sin procesar → **{'CUMPLE' if vol['cumple_requisito'] else 'NO CUMPLE'}**.\n"
            f"- **Integración de fuentes heterogéneas:** {fmt(etl['tao']['E7_escritura']['filas_escritas'])} observaciones "
            f"diarias TAO ({fmt(etl['tao']['E7_escritura']['boyas'])} boyas) y "
            f"{fmt(etl['ersst']['E7_escritura']['filas_escritas'])} celdas-mes ERSST curadas en Parquet.\n"
            f"- **Índice ENSO:** {fmt(t3['meses'])} meses de Niño 3.4 ({t3['rango'][0][:7]} a {t3['rango'][1][:7]}); "
            f"fases: {', '.join(f'{k} {fmt(v)} meses' for k, v in sorted(t3['por_fase'].items()))}. "
            f"Validado contra el ONI oficial NOAA CPC: r = {oni['correlacion']:.4f}, concordancia de fase "
            f"{oni['concordancia_fase_pct']:.1f}%.\n"
            f"- **MongoDB (replica set 3 nodos):** {fmt(docs)} documentos en 6 colecciones, carga idempotente con "
            "write/read concern `majority`; consultas históricas sobre secundarios.\n"
            f"- **Calidad:** {pasa}/{len(qc['resumen'])} controles PASAN.\n")
        idem = carga.get("idempotencia")
        L.append("\n**Alineación con los objetivos específicos (Sección II) y la propuesta de resultados (Sección V / Tabla 6):**\n")
        L.append(tabla(["Objetivo / resultado propuesto", "Evidencia de la Fase 3"], [
            ["Integrar fuentes heterogéneas (TAO diario + ERSST mensual)",
             f"{fmt(etl['tao']['E7_escritura']['filas_escritas'])} obs. TAO + "
             f"{fmt(etl['ersst']['E7_escritura']['filas_escritas'])} celdas-mes ERSST en un esquema curado común (Parquet)"],
            ["Procesamiento distribuido por lotes (Spark)", "ETL E1–E7, 3 trabajos MapReduce/ventana (E8), carga E9"],
            ["Modelo NoSQL documental con alta disponibilidad",
             f"MongoDB replica set 3 nodos, 6 colecciones, {fmt(docs)} documentos"
             + (f"; reproceso idempotente verificado ({', '.join(idem.get('lotes_reprocesados', []))})" if idem else "")],
            ["Identificar y caracterizar las fases ENSO",
             f"ONI {t3['rango'][0][:7]}–{t3['rango'][1][:7]} validado contra NOAA CPC (r = {oni['correlacion']:.4f})"],
            ["Calidad y trazabilidad de datos", f"{pasa}/{len(qc['resumen'])} controles (Tabla 17) superados; SHA-256 por archivo"],
        ]))

    # ---------------- hallazgos (todos derivados de resultados reales)
    if q and qc:
        L.append("## Hallazgos principales\n")
        cs = {c["id"]: c for c in q["consultas"]}
        qcs = {c["id"]: c["resultado"] for c in qc["controles"]}
        q1 = cs["Q1"]["resultado"]
        if q1:
            mx = max(q1, key=lambda r: r.get("sst") or -99)
            L.append(f"- **El Niño 1997-98 in situ (Q1, boya 0N110W):** SST de {q1[0]['sst']} °C ({q1[0]['mes']}) a "
                     f"{mx['sst']} °C ({mx['mes']}); viento zonal de {q1[0]['viento_zonal']} a "
                     f"{max(r.get('viento_zonal') or -99 for r in q1)} m/s (debilitamiento de los alisios del este).")
        q2 = cs["Q2"]["resultado"]
        if q2:
            difs = [r["diferencia"] for r in q2 if r.get("diferencia") is not None]
            L.append(f"- **Boya vs reconstrucción (Q2):** {len(q2)} meses emparejados; diferencia media boya − ERSST "
                     f"{sum(difs) / len(difs):+.2f} °C (rango {min(difs):+.2f} a {max(difs):+.2f}).")
        q3 = cs["Q3"]["resultado"]
        if q3:
            L.append("- **Costa de Perú (Q3, $geoWithin):** anomalía media de SST por fase: "
                     + "; ".join(f"{r['fase']} {r['anomalia_prom']:+.3f} °C (máx {r['anomalia_max']:+.2f})" for r in q3) + ".")
        q5 = {r["fase"]: r for r in cs["Q5"]["resultado"]}
        if "El Nino" in q5 and "La Nina" in q5:
            L.append("- **Variables TAO por fase (Q5):** " + "; ".join(
                f"{v} El Niño {q5['El Nino'][v]} vs La Niña {q5['La Nina'][v]}"
                for v in ("sst", "temp_aire", "viento_zonal") if q5["El Nino"].get(v) is not None) + ".")
        c9 = qcs.get("C9", {})
        for f, v in c9.items():
            if isinstance(v, dict) and "primer_mes_con_dif_>0.001C" in v:
                L.append(f"- **{f} vs ERSST global (C9):** r = {v['correlacion']:.6f}; idénticos hasta "
                         f"{v['primer_mes_con_dif_>0.001C']} ({fmt(v['filas_identicas_antes_de_esa_fecha'])} filas); desde "
                         f"entonces {fmt(v['filas_con_dif_>0.001C'])} filas difieren > 0.001 °C (|dif| máx "
                         f"{v['dif_abs_max']:.3f} °C): el extracto Kaggle es la misma fuente ERSST v5, tomada antes de "
                         "revisiones posteriores de NOAA a los meses recientes.")
        oni = qcs.get("C10", {}).get("oni_vs_noaa_cpc")
        if oni:
            L.append(f"- **ONI propio vs NOAA CPC (C10):** r = {oni['correlacion']:.4f}, |dif| media "
                     f"{oni['dif_abs_media']:.3f} °C, concordancia de fase {oni['concordancia_fase_pct']:.1f}% en "
                     f"{oni['meses_comparados']} meses ({oni['desde']} a {oni['hasta']}).")
        L.append("")

    # ---------------- volumen
    if vol:
        L.append("## 2. Volumen real verificado\n")
        L.append(f"**Metodología.** {vol['metodologia']}\n")
        L.append(tabla(["Zona", "Archivos", "Bytes", "MB", "MiB", "Filas / celdas oceánicas", "Celdas de relleno descartadas"],
                       [[z, d["archivos"], d["bytes"], d["MB"], d["MiB"], d["filas_o_celdas"], d["celdas_relleno_descartadas"]]
                        for z, d in vol["por_zona"].items()]
                       + [["**TOTAL**", vol["total_archivos"], vol["total_bytes"], vol["total_MB"], vol["total_MiB"], "", ""]]))
        L.append(f"\nRango requerido {vol['rango_requerido_MB']} MB → cumple: **{fmt(vol['cumple_requisito'])}**. "
                 "Manifiesto por archivo (SHA-256, tamaño, URL, fecha de descarga): `data/raw/_manifiesto_lotes_ingesta.json` "
                 "y colección `lotes_ingesta`.\n\n![volumen](figures/F1_volumen_por_zona.png)\n")

    # ---------------- ETL
    if etl:
        L.append("## 3. ETL Spark (Tabla 15, E1–E7)\n")
        for fuente in ("tao", "ersst"):
            L.append(f"### {fuente.upper()}\n```json\n{json.dumps(etl[fuente], indent=1, ensure_ascii=False)}\n```\n")
    if mr:
        L.append("## 4. Trabajos MapReduce sobre Spark (Tabla 16, E8)\n")
        L.append(tabla(["Trabajo", "Resultado"], [[k, json.dumps(v, ensure_ascii=False)] for k, v in mr.items()
                                                   if k != "generado_utc"]))
        L.append("\n![ONI](figures/F4_oni_serie.png)\n")
    if carga:
        L.append("## 5. Carga MongoDB (E9)\n")
        L.append(f"Write concern: `{carga.get('write_concern')}`; read concern: `{carga.get('read_concern')}`.\n\n")
        L.append(tabla(["Colección", "Lotes", "Docs esperados", "Docs en Mongo", "Borrados previos (idempotencia)", "Segundos", "Docs/s"],
                       [[k, v.get("lotes", ""), v.get("docs_esperados", ""), v.get("docs_en_mongo", v.get("documentos")),
                         v.get("borrados_previos", ""), v.get("segundos", ""), v.get("docs_por_segundo", "")]
                        for k, v in carga["colecciones"].items()]))
        if "idempotencia" in carga:
            L.append(f"\n**Prueba de idempotencia:** `{json.dumps(carga['idempotencia'], ensure_ascii=False)}`\n")
    if q:
        L.append(f"## 6. Consultas analíticas Q1–Q6\n\nEjecutadas en mongosh con readPreference "
                 f"`{q['read_preference']}` (primario: {q['primario']}).\n")
        for c in q["consultas"]:
            L.append(f"### {c['id']} — {c['titulo']}\nColección `{c['coleccion']}`, {c['ms']} ms, servida por "
                     f"`{c['servido_por']}`, {c['n_resultados']} filas.\n")
            filas = c["resultado"][:30]
            if filas:
                cab = list(filas[0].keys())
                L.append(tabla(cab, [[json.dumps(f.get(k), ensure_ascii=False) if isinstance(f.get(k), (dict, list))
                                      else f.get(k, "") for k in cab] for f in filas]))
            L.append("")
        L.append("![Q2](figures/F6_boya_vs_ersst.png)\n")
    if qc:
        L.append("## 7. Controles de calidad (Tabla 17)\n")
        L.append(tabla(["ID", "Control", "Criterio", "Estado"],
                       [[c["id"], c["control"], c["criterio"], f"**{c['estado']}**"] for c in qc["controles"]]))
        L.append("\nDetalle completo: `reports/results/controles_calidad.json`.\n")
        L.append("![C9 dispersión](figures/F2_kaggle_vs_global_dispersion.png)\n\n"
                 "![C9 serie](figures/F3_kaggle_vs_global_serie.png)\n\n![C10 ONI](figures/F5_oni_vs_cpc.png)\n")
    with open(os.path.join(REPORTES, "REPORTE_FASE3.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(L))
    print("reporte escrito")


if __name__ == "__main__":
    main()
