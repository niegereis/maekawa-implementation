#!/usr/bin/env bash
# Campanha de falhas do Cluster Store (TP3, trilha A1, familia F2 + queda de backup).
#
# uso: scripts/store-campaign.sh [REPS] [CENARIOS...]
#      scripts/store-campaign.sh 3                       # tudo, 3 repeticoes por cenario
#      scripts/store-campaign.sh 3 idle normal           # so estes
#
# Cenarios:
#   normal               carga sem falha (referencia)
#   idle                 F2 momento 1: primario cai sem pedido em andamento
#   received_unconfirmed F2 momento 2: primario recebe o WRITE e cai antes de confirmar
#   during_propagation   F2 momento 3: primario manda REPLICATE e cai antes de fechar o quorum
#   backup_crash         queda de um BACKUP (nao do primario), confirmacao por quorum
#   backup_crash_all     queda de um BACKUP com confirmacao por todos (STORE_CONFIRM=all)
#
# Cada rodada: local-run.sh com STORE_ENABLED=true; a falha e injetada pela API HTTP do membro
# (primario descoberto em /status); reviver depois de REVIVE_AFTER_S. Saida em $ROOT/<cenario>/<rep>.
# Ao final: scripts/store_metrics.py gera $ROOT/resumo.md.
set -uo pipefail
cd "$(dirname "$0")/.."

REPS="${1:-3}"
shift || true
SCEN=("$@")
[ ${#SCEN[@]} -eq 0 ] && SCEN=(normal idle received_unconfirmed during_propagation backup_crash backup_crash_all)

BASE="${BASE:-7200}"
API_BASE=$((BASE + 500))          # membro i: API HTTP em API_BASE+i (ver scripts/local-run.sh)
ACCESSES="${ACCESSES:-30}"
THINK_MIN="${THINK_MIN:-300}"
THINK_MAX="${THINK_MAX:-600}"
FAULT_AT_S="${FAULT_AT_S:-3}"
REVIVE_AFTER_S="${REVIVE_AFTER_S:-5}"
ROOT="${ROOT:-logs/campaign}"

api() {  # api <METODO> <membro> <caminho> [corpo-json]
  local m=$1 i=$2 path=$3 body=${4:-}
  if [ -n "$body" ]; then
    curl -s -m 2 -X "$m" -H 'Content-Type: application/json' -d "$body" "http://127.0.0.1:$((API_BASE + i))$path"
  else
    curl -s -m 2 -X "$m" "http://127.0.0.1:$((API_BASE + i))$path"
  fi
}

primary_member() {
  local i
  for i in 0 1 2; do
    if api GET "$i" /status 2>/dev/null | grep -q '"primary":true'; then echo "$i"; return; fi
  done
  echo 0
}

backup_member() {
  local p i
  p=$(primary_member)
  for i in 0 1 2; do
    [ "$i" != "$p" ] && { echo "$i"; return; }
  done
  echo 1
}

wait_crashed() {  # espera o membro $1 cair (ate 30 s)
  local i=$1 t
  for t in $(seq 1 60); do
    api GET "$i" /status 2>/dev/null | grep -q '"crashed":true' && return 0
    sleep 0.5
  done
  return 1
}

inject() {  # inject <cenario>
  local scen=$1 p b
  sleep "$FAULT_AT_S"
  case "$scen" in
    normal) ;;
    idle)
      p=$(primary_member); echo "  [falha] primario store-$p cai (ocioso)"
      api POST "$p" /crash >/dev/null
      sleep "$REVIVE_AFTER_S"; echo "  [volta] store-$p revive"
      api POST "$p" /revive >/dev/null ;;
    received_unconfirmed|during_propagation)
      p=$(primary_member)
      local point=received_unconfirmed; [ "$scen" = during_propagation ] && point=during_propagation
      echo "  [armado] store-$p cai no proximo WRITE ($point)"
      api POST "$p" /fault "{\"point\":\"$point\"}" >/dev/null
      wait_crashed "$p" && echo "  [falha] store-$p caiu" || echo "  [aviso] store-$p nao caiu em 30 s"
      sleep "$REVIVE_AFTER_S"; echo "  [volta] store-$p revive"
      api POST "$p" /revive >/dev/null ;;
    backup_crash|backup_crash_all)
      b=$(backup_member); echo "  [falha] backup store-$b cai"
      api POST "$b" /crash >/dev/null
      sleep "$REVIVE_AFTER_S"; echo "  [volta] store-$b revive (catch-up pelo primario)"
      api POST "$b" /revive >/dev/null ;;
  esac
}

for scen in "${SCEN[@]}"; do
  for rep in $(seq 1 "$REPS"); do
    out="$ROOT/$scen/$rep"
    rm -rf "$out"
    mkdir -p "$out"
    confirm=quorum
    [ "$scen" = backup_crash_all ] && confirm=all
    echo "== $scen #$rep (confirmacao=$confirm) -> $out"
    inject "$scen" &
    inj=$!
    OUT="$out" STORE_ENABLED=true STORE_CONFIRM="$confirm" \
      scripts/local-run.sh "$ACCESSES" "$THINK_MIN" "$THINK_MAX" > "$out.run.log" 2>&1 || true
    wait "$inj" 2>/dev/null || true
    python3 scripts/verify_store.py "$out" > "$out/verify.txt" 2>&1
    echo "  verify: $(grep -E 'aplicado_mais|nao_aplicado|FALHA|convergiram' "$out/verify.txt" | tr '\n' ' ')"
    sleep 1
  done
done

python3 scripts/store_metrics.py "$ROOT" | tail -n +1
