#!/usr/bin/env bash
# Prueba de tolerancia a fallos (CAP/PACELC) sobre el replica set rs0. Se ejecuta desde el host:
#   bash src/mongo/prueba_tolerancia.sh
# A) cae el PRIMARY -> tiempo de eleccion, escritura w:majority con 2/3 nodos, lecturas.
# B) un solo nodo vivo (minoria) -> la escritura majority se rechaza; la lectura responde.
# C) recuperacion -> tiempo hasta 1 PRIMARY + 2 SECONDARY y conteos iguales en los 3 nodos.
# Resultado: reports/results/tolerancia.json
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.." || exit 1
OUT=reports/results/tolerancia.json
RS="mongodb://mongo1:27017,mongo2:27017,mongo3:27017/enso?replicaSet=rs0"
ahora() { date +%s.%N; }
dif() { awk -v a="$1" -v b="$2" 'BEGIN{printf "%.1f", b-a}'; }
msh() { docker exec "$1" mongosh --quiet "$2" --eval "$3" 2>&1 | tail -1; }
primario() { for n in mongo1 mongo2 mongo3; do
    r=$(docker exec "$n" mongosh --quiet --eval 'try{rs.status().members.filter(m=>m.stateStr=="PRIMARY").map(m=>m.name.split(":")[0]).join("")}catch(e){""}' 2>/dev/null | tail -1)
    [ -n "$r" ] && { echo "$r"; return; }; done; }

P=$(primario); echo "PRIMARY inicial: $P"
VIVOS=$(echo mongo1 mongo2 mongo3 | tr ' ' '\n' | grep -v "^$P$" | tr '\n' ' ')
OTRO=$(echo $VIVOS | cut -d' ' -f1); TERCERO=$(echo $VIVOS | cut -d' ' -f2)

# ---------------- A
t0=$(ahora); docker stop -t 5 "$P" >/dev/null
NP=""; while [ -z "$NP" ] || [ "$NP" = "$P" ]; do NP=$(docker exec "$OTRO" mongosh --quiet --eval 'try{rs.status().members.filter(m=>m.stateStr=="PRIMARY").map(m=>m.name.split(":")[0]).join("")}catch(e){""}' 2>/dev/null | tail -1); sleep 0.3; done
t1=$(ahora); ELEC=$(dif "$t0" "$t1"); echo "A) nuevo PRIMARY $NP en ${ELEC}s"
ESCR_A=$(msh "$OTRO" "$RS" 'try{const r=db.prueba_cap.insertOne({fase:"A",t:new Date()},{writeConcern:{w:"majority",wtimeout:10000}}); r.acknowledged?"ACEPTADA":"NO"}catch(e){"RECHAZADA: "+e.codeName}')
LECT_OK=0; for i in 1 2 3 4; do
  r=$(msh "$OTRO" "$RS&readPreference=secondaryPreferred" 'try{db.obs_tao.countDocuments({"meta.boya_id":"0N110W"})}catch(e){-1}')
  [ "$r" != "-1" ] && LECT_OK=$((LECT_OK+1)); done
echo "A) escritura majority: $ESCR_A; lecturas ok: $LECT_OK/4"

# ---------------- B (queda un solo nodo: minoria)
docker stop -t 5 "$NP" >/dev/null; SOLO=$( [ "$NP" = "$OTRO" ] && echo "$TERCERO" || echo "$OTRO" )
sleep 3
ESCR_B=$(msh "$SOLO" "mongodb://$SOLO:27017/enso?directConnection=true" 'try{db.prueba_cap.insertOne({fase:"B"},{writeConcern:{w:"majority",wtimeout:5000}}); "ACEPTADA"}catch(e){"RECHAZADA: "+e.codeName}')
LECT_B=$(msh "$SOLO" "mongodb://$SOLO:27017/enso?directConnection=true&readPreference=secondaryPreferred" 'const t=Date.now(); const n=db.obs_tao.countDocuments({"meta.boya_id":"0N110W"}); (Date.now()-t)+"ms n="+n')
ESTADO_B=$(msh "$SOLO" "mongodb://$SOLO:27017/?directConnection=true" 'rs.status().members.filter(m=>m.self)[0].stateStr')
echo "B) nodo $SOLO ($ESTADO_B): escritura majority $ESCR_B; lectura $LECT_B"

# ---------------- C
t2=$(ahora); docker start "$P" "$NP" >/dev/null
while true; do
  s=$(docker exec "$SOLO" mongosh --quiet --eval 'try{const m=rs.status().members; m.filter(x=>x.stateStr=="PRIMARY").length+"/"+m.filter(x=>x.stateStr=="SECONDARY").length}catch(e){"0/0"}' 2>/dev/null | tail -1)
  [ "$s" = "1/2" ] && break; sleep 0.5; done
t3=$(ahora); REC=$(dif "$t2" "$t3"); echo "C) 1 PRIMARY + 2 SECONDARY en ${REC}s"
sleep 5
CONTEOS=""
for n in mongo1 mongo2 mongo3; do
  c=$(msh "$n" "mongodb://$n:27017/enso?directConnection=true&readPreference=secondaryPreferred" 'db.obs_tao.countDocuments({})+db.sst_ersst.countDocuments({})')
  CONTEOS="$CONTEOS\"$n\": $c, "; done
msh mongo1 "$RS" 'db.prueba_cap.drop()' >/dev/null
PF=$(primario)
cat > "$OUT" <<EOF
{"ejecutado_utc": "$(date -u +%FT%TZ)",
 "A_cae_primario": {"primario_detenido": "$P", "nuevo_primario": "$NP", "segundos_eleccion": $ELEC,
                    "escritura_majority_2_de_3": "$ESCR_A", "lecturas_ok": "$LECT_OK/4"},
 "B_minoria": {"nodo_vivo": "$SOLO", "estado": "$ESTADO_B", "escritura_majority": "$ESCR_B", "lectura": "$LECT_B"},
 "C_recuperacion": {"segundos_hasta_1P_2S": $REC, "primario_final": "$PF",
                    "docs_obs_tao_mas_sst_ersst_por_nodo": {${CONTEOS%, }}},
 "config": {"electionTimeoutMillis": 30000, "heartbeatTimeoutSecs": 30, "nota": "3 nodos en un mismo host Docker"}}
EOF
cat "$OUT"
