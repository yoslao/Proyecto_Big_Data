// Fase 3 - Tarea 6: Consultas analiticas Q1-Q6 (Seccion VII) en mongosh.
// Ejecucion (lecturas historicas con DISPONIBILIDAD -> secundarios):
//   docker exec mongo1 mongosh --quiet \
//     "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/enso?replicaSet=rs0&readPreference=secondaryPreferred" \
//     /consultas/consultas.js > reports/results/consultas.json
db.getMongo().setReadPref("secondaryPreferred");
const BOYA = "0N110W";          // boya ecuatorial TAO 0N 110W (Pacifico oriental)
const T0 = ISODate("1997-01-01T00:00:00Z"), T1 = ISODate("1999-01-01T00:00:00Z");
// Franja oceanica frente a la costa de Peru (3S-19S), en lon/lat WGS84
const COSTA_PERU = { type: "Polygon", coordinates: [[[-86, -2], [-79, -2], [-69, -19], [-76, -19], [-86, -2]]] };

function servidor(coll, pipeline) {
  try {
    const e = db.getCollection(coll).explain("queryPlanner").aggregate(pipeline);
    const si = e.serverInfo || (e.shards && Object.values(e.shards)[0].serverInfo) ||
               (e.stages && e.stages[0] && e.stages[0].$cursor && e.stages[0].$cursor.serverInfo);
    return si ? si.host + ":" + si.port : "desconocido";
  } catch (err) { return "explain no disponible: " + err.message; }
}
function q(id, titulo, coll, pipeline) {
  const t = Date.now();
  const r = db.getCollection(coll).aggregate(pipeline, { allowDiskUse: true }).toArray();
  return { id, titulo, coleccion: coll, pipeline, ms: Date.now() - t, servido_por: servidor(coll, pipeline),
           n_resultados: r.length, resultado: r };
}

const out = { ejecutado_utc: new Date(), read_preference: db.getMongo().getReadPrefMode(),
              primario: rs.status().members.filter(m => m.stateStr === "PRIMARY")[0].name, consultas: [] };

// Q1 Serie temporal mensual por boya (obs_tao, time-series) durante El Nino 1997-98
out.consultas.push(q("Q1", "Serie temporal mensual de la boya " + BOYA + " (1997-1998)", "obs_tao", [
  { $match: { "meta.boya_id": BOYA, fecha: { $gte: T0, $lt: T1 } } },
  { $group: { _id: { $dateTrunc: { date: "$fecha", unit: "month", timezone: "UTC" } },
              dias: { $sum: 1 }, sst: { $avg: "$sst" }, temp_aire: { $avg: "$temp_aire" },
              viento_zonal: { $avg: "$viento_zonal" }, humedad: { $avg: "$humedad" },
              dias_sin_sst: { $sum: { $cond: [{ $in: ["sst", "$faltantes"] }, 1, 0] } } } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, mes: { $dateToString: { date: "$_id", format: "%Y-%m" } }, dias: 1, dias_sin_sst: 1,
                sst: { $round: ["$sst", 2] }, temp_aire: { $round: ["$temp_aire", 2] },
                viento_zonal: { $round: ["$viento_zonal", 2] }, humedad: { $round: ["$humedad", 1] } } }
]));

// Q2 Comparacion boya (in situ) vs celda ERSST (reconstruccion) mes a mes
out.consultas.push(q("Q2", "Boya " + BOYA + " vs celda ERSST 2x2 correspondiente (1997-1998)", "agg_tao_mensual", [
  { $match: { boya_id: BOYA, fecha: { $gte: T0, $lt: T1 }, "variables.sst.prom": { $exists: true } } },
  { $lookup: { from: "sst_ersst", let: { c: "$celda_ersst", f: "$fecha" }, as: "ersst", pipeline: [
      { $match: { "meta.fuente": "ersst_global", $expr: { $and: [
          { $eq: ["$meta.celda_id", "$$c"] }, { $eq: ["$fecha", "$$f"] }] } } },
      { $project: { _id: 0, sst: 1, anomalia: 1 } }] } },
  { $unwind: "$ersst" },
  { $project: { _id: 0, mes: { $dateToString: { date: "$fecha", format: "%Y-%m" } }, celda: "$celda_ersst",
                fase: 1, sst_boya: { $round: ["$variables.sst.prom", 2] }, sst_ersst: { $round: ["$ersst.sst", 2] },
                diferencia: { $round: [{ $subtract: ["$variables.sst.prom", "$ersst.sst"] }, 2] },
                anomalia_ersst: { $round: ["$ersst.anomalia", 2] } } },
  { $sort: { mes: 1 } }
]));

// Q3 Consulta espacial ($geoWithin) costa de Peru: anomalia media por fase ENSO (1980-2026)
out.consultas.push(q("Q3", "Costa de Peru ($geoWithin): anomalia SST por fase ENSO, 1980-2026", "sst_ersst", [
  { $match: { "meta.fuente": "ersst_global", fecha: { $gte: ISODate("1980-01-01T00:00:00Z") },
              ubicacion: { $geoWithin: { $geometry: COSTA_PERU } } } },
  { $lookup: { from: "enso_nino34", localField: "fecha", foreignField: "fecha", as: "e" } },
  { $unwind: "$e" },
  { $group: { _id: "$e.fase", celdas: { $addToSet: "$meta.celda_id" }, n: { $sum: 1 },
              sst_prom: { $avg: "$sst" }, anomalia_prom: { $avg: "$anomalia" },
              anomalia_max: { $max: "$anomalia" }, anomalia_min: { $min: "$anomalia" } } },
  { $project: { _id: 0, fase: "$_id", n_celda_mes: "$n", celdas: { $size: "$celdas" },
                sst_prom: { $round: ["$sst_prom", 2] }, anomalia_prom: { $round: ["$anomalia_prom", 3] },
                anomalia_max: { $round: ["$anomalia_max", 2] }, anomalia_min: { $round: ["$anomalia_min", 2] } } },
  { $sort: { anomalia_prom: -1 } }
]));

// Q4 Resumen de fases ENSO por decada (meses por fase)
out.consultas.push(q("Q4", "Meses por fase ENSO y decada (ONI, regla de 5 temporadas)", "enso_nino34", [
  { $match: { oni: { $exists: true } } },
  { $group: { _id: { decada: "$decada", fase: "$fase" }, meses: { $sum: 1 }, oni_prom: { $avg: "$oni" },
              oni_max: { $max: "$oni" }, oni_min: { $min: "$oni" } } },
  { $group: { _id: "$_id.decada", fases: { $push: { k: "$_id.fase", v: "$meses" } },
              oni_max: { $max: "$oni_max" }, oni_min: { $min: "$oni_min" } } },
  { $project: { _id: 0, decada: "$_id", oni_max: 1, oni_min: 1,
                meses: { $arrayToObject: "$fases" } } },
  { $sort: { decada: 1 } }
]));

// Q5 Comparacion de variables TAO por fase (promedios ponderados por n de observaciones)
const VARS = ["sst", "temp_aire", "viento_zonal", "viento_meridional", "humedad"];
const g5 = { _id: "$fase", boya_meses: { $sum: 1 } };
VARS.forEach(v => {
  g5[v + "_s"] = { $sum: { $multiply: [{ $ifNull: ["$variables." + v + ".prom", 0] }, { $ifNull: ["$variables." + v + ".n", 0] }] } };
  g5[v + "_n"] = { $sum: { $ifNull: ["$variables." + v + ".n", 0] } };
});
const p5 = { _id: 0, fase: "$_id", boya_meses: 1 };
VARS.forEach(v => { p5[v] = { $cond: [{ $gt: ["$" + v + "_n", 0] }, { $round: [{ $divide: ["$" + v + "_s", "$" + v + "_n"] }, 3] }, null] };
                    p5["n_" + v] = "$" + v + "_n"; });
out.consultas.push(q("Q5", "Variables TAO por fase ENSO (1980-1998, ponderado por n)", "agg_tao_mensual", [
  { $match: { fase: { $exists: true } } }, { $group: g5 }, { $project: p5 }, { $sort: { fase: 1 } }
]));
// Nota: $ifNull(.., 0) solo anula la contribucion de un subdocumento ausente en la SUMA ponderada
// (peso n=0); no imputa un valor de medicion.

// Q6 Vista aplanada para graficar (boya-mes con fase y ONI)
db.getSiblingDB("enso").getCollectionNames().includes("v_tao_enso_plano") || db.createView(
  "v_tao_enso_plano", "agg_tao_mensual", [
    { $project: { _id: 0, boya_id: 1, fecha: 1, fase: 1, oni: 1, n_obs: 1,
                  lon: { $arrayElemAt: ["$ubicacion.coordinates", 0] }, lat: { $arrayElemAt: ["$ubicacion.coordinates", 1] },
                  sst: "$variables.sst.prom", temp_aire: "$variables.temp_aire.prom",
                  viento_zonal: "$variables.viento_zonal.prom", humedad: "$variables.humedad.prom" } }]);
const q6 = q("Q6", "Vista aplanada v_tao_enso_plano (muestra: boya " + BOYA + ", 1997)", "v_tao_enso_plano", [
  { $match: { boya_id: BOYA, fecha: { $gte: T0, $lt: ISODate("1998-01-01T00:00:00Z") } } }, { $sort: { fecha: 1 } }
]);
q6.total_filas_vista = db.v_tao_enso_plano.countDocuments({});
out.consultas.push(q6);

print(EJSON.stringify(out, null, 1, { relaxed: true }));
