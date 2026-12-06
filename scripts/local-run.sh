#!/usr/bin/env bash
# Sobe 7 nos + observador em processos locais (localhost:BASE..BASE+6, observer :BASE+100;
# BASE=7200 por padrao, porque o macOS ocupa a 7000 com o AirPlay Receiver),
# API do observador em localhost:BASE+180 (GET/POST /mode, GET /stats);
# dispara 7 clientes e espera. Serve para testar o transporte TCP sem Kubernetes.
#
# uso: scripts/local-run.sh [ACCESSES] [THINK_MIN_MS] [THINK_MAX_MS] [VARIANT] [SYNC_ENABLED]
#      scripts/local-run.sh --accesses 20 0 0
# sem ACCESSES: modo continuo (padrao), os clientes pedem sem parar ate Ctrl-C.
# ex.: scripts/local-run.sh                  # continuo, sem pausa
#      scripts/local-run.sh 5 0 0            # rodada finita: alta contencao, 5 acessos por cliente
#      scripts/local-run.sh 3 0 0 resolution false   # instrumentacao sem protocolo
#
# TP3 (Cluster Store, trilha A1): STORE_ENABLED=true sobe store-0..store-2 (localhost:BASE+400..402,
# API HTTP de cada um em BASE+500..502) e os nos passam a escrever de verdade em R. A familia de
# falha F2 (ocioso / recebido-sem-confirmar / durante-a-propagacao) e disparada ao vivo com
# curl -XPOST localhost:$((BASE+500))/fault -d '{"point":"idle"}' (ou pelo painel); STORE_CRASH_CHANCE
# (0..1) liga a variante probabilistica desde a subida.
#      STORE_ENABLED=true scripts/local-run.sh 10 0 0
#      STORE_ENABLED=true STORE_CRASH_CHANCE=0.05 scripts/local-run.sh
set -euo pipefail
cd "$(dirname "$0")/.."

ACCESSES="${ACCESSES:-}"
POS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --accesses)
      ACCESSES="${2:?--accesses precisa de um inteiro}"
      shift 2 ;;
    --accesses=*)
      ACCESSES="${1#--accesses=}"
      shift ;;
    -h|--help)
      sed -n '2,9p' "$0"
      exit 0 ;;
    --)
      shift
      POS+=("$@")
      break ;;
    -*)
      echo "flag desconhecida: $1 (esperado: --accesses N)" >&2
      exit 1 ;;
    *)
      POS+=("$1")
      shift ;;
  esac
done
n=${#POS[@]}
[ -z "$ACCESSES" ] && [ "$n" -ge 1 ] && ACCESSES="${POS[0]}"
if [ -z "$ACCESSES" ]; then CONTINUOUS=true; ACCESSES=20; else CONTINUOUS=false; fi
THINK_MIN=0;           [ "$n" -ge 2 ] && THINK_MIN="${POS[1]}"
THINK_MAX=0;           [ "$n" -ge 3 ] && THINK_MAX="${POS[2]}"
VARIANT=resolution;    [ "$n" -ge 4 ] && VARIANT="${POS[3]}"
SYNC=true;             [ "$n" -ge 5 ] && SYNC="${POS[4]}"
JAR=target/maekawa.jar
OUT="${OUT:-logs/local/$(date +%Y%m%d-%H%M%S)}"
JVM_OPTS="-XX:+UseSerialGC -Xmx96m -XX:TieredStopAtLevel=1"
BASE="${BASE:-7200}"

STORE_ENABLED="${STORE_ENABLED:-false}"
STORE_MEMBERS="${STORE_MEMBERS:-3}"
STORE_BASE="${STORE_BASE:-$((BASE + 400))}"   # store-i em STORE_BASE+i; API HTTP em STORE_BASE+100+i

[ -f "$JAR" ] || { echo "faltou $JAR; rode: mvn -q -DskipTests package"; exit 1; }
mkdir -p "$OUT"

export PEER_ADDR_PATTERN="localhost:$((BASE / 100))%02d"
export OBSERVER_ADDR="localhost:$((BASE + 100))"
export STORE_ENABLED STORE_MEMBERS
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT

if [ "$STORE_ENABLED" = true ]; then
  export STORE_ADDR_PATTERN="localhost:$((STORE_BASE / 100))%02d"
  mkdir -p "$OUT/store-log"
  for i in $(seq 0 $((STORE_MEMBERS - 1))); do
    ROLE=store PROCESS_ID=$i LISTEN_PORT=$((STORE_BASE + i)) STORE_HTTP_PORT=$((STORE_BASE + 100 + i)) \
      STORE_CRASH_CHANCE="${STORE_CRASH_CHANCE:-0}" STORE_LOG_DIR="$OUT/store-log" \
      java $JVM_OPTS -jar "$JAR" > "$OUT/store-$i.jsonl" 2>"$OUT/store-$i.err" &
    pids+=($!)
  done
  echo "Cluster Store em localhost:$((STORE_BASE))..$((STORE_BASE + STORE_MEMBERS - 1)); API em +100 (ex.: curl -XPOST localhost:$((STORE_BASE + 100))/fault -d '{\"point\":\"idle\"}')"
  sleep 1
fi

# o observador precisa do mesmo SYNC_ENABLED: ele anuncia o modo da epoca 0 aos nos.
# API em http://localhost:$((BASE + 180))/mode (HTTP_PORT sobrescreve)
ROLE=observer LISTEN_PORT=$((BASE + 100)) SYNC_ENABLED="$SYNC" HTTP_PORT="${HTTP_PORT:-$((BASE + 180))}" java $JVM_OPTS -jar "$JAR" > "$OUT/observer.jsonl" 2>"$OUT/observer.err" &
pids+=($!)
for i in 0 1 2 3 4 5 6; do
  ROLE=node PROCESS_ID=$i LISTEN_PORT=$((BASE + i)) VARIANT="$VARIANT" SYNC_ENABLED="$SYNC" \
    CS_MIN_MS="${CS_MIN_MS:-200}" CS_MAX_MS="${CS_MAX_MS:-1000}" \
    java $JVM_OPTS -jar "$JAR" > "$OUT/sync-$i.jsonl" 2>"$OUT/sync-$i.err" &
  pids+=($!)
done
sleep 1.5

cpids=()
for i in 0 1 2 3 4 5 6; do
  ROLE=client CLIENT_ID=$i ACCESSES="$ACCESSES" CONTINUOUS="$CONTINUOUS" THINK_MIN_MS="$THINK_MIN" THINK_MAX_MS="$THINK_MAX" \
    REQUEST_TIMEOUT_MS="${REQUEST_TIMEOUT_MS:-60000}" \
    java $JVM_OPTS -jar "$JAR" > "$OUT/client-$i.jsonl" 2>"$OUT/client-$i.err" &
  cpids+=($!)
done
[ "$CONTINUOUS" = true ] && echo "modo continuo: os clientes pedem sem parar; Ctrl-C encerra tudo (logs em $OUT)"
rc=0
for p in "${cpids[@]}"; do wait "$p" || rc=1; done
sleep 0.5
echo "logs em $OUT (clientes rc=$rc)"
exit $rc
