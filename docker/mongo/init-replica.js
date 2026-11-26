// Inicializa el replica set rs0 de 3 nodos (idempotente).
try {
  const st = rs.status();
  print("Replica set ya inicializado: " + st.set);
} catch (e) {
  rs.initiate({
    _id: "rs0",
    members: [
      { _id: 0, host: "mongo1:27017", priority: 2 },
      { _id: 1, host: "mongo2:27017", priority: 1 },
      { _id: 2, host: "mongo3:27017", priority: 1 }
    ],
    // Los 3 nodos comparten un mismo host: bajo saturacion de CPU los heartbeats se retrasan
    // y provocaban elecciones espurias durante la carga. Se amplian los tiempos de espera.
    settings: { electionTimeoutMillis: 30000, heartbeatTimeoutSecs: 30 }
  });
  print("Replica set rs0 iniciado");
}
let intentos = 0;
while (intentos++ < 60) {
  try {
    const p = rs.status().members.filter(m => m.stateStr === "PRIMARY");
    if (p.length === 1) { print("PRIMARY: " + p[0].name); break; }
  } catch (e) {}
  sleep(1000);
}
