#!/usr/bin/env python3
"""Verificador do Cluster Store (TP3, trilha A1) a partir dos logs de uma rodada.

uso: scripts/verify_store.py logs/<overlay>/<rep>

Le sync-*.jsonl (evento STORE_RESULT: o que o cliente, via o nó do Sync, recebeu do Store -
COMMITTED ou UNKNOWN) e <out>/store-log/store-*.log (o log append-only de cada membro, se
STORE_LOG_DIR apontou para lá - scripts/local-run.sh com STORE_ENABLED=true já aponta para
"<out>/store-log"; num cluster k8s, copie primeiro cada /data/store-i.log de dentro do pod:
  kubectl -n maekawa cp store-0:/data/store-0.log <out>/store-log/store-0.log   (e para 1, 2)

Classifica cada request_id visto (comparando o que o cliente recebeu com o que de fato está
nos 3 logs) em:
  not_applied        nenhum membro tem a entrada - o UNKNOWN estava certo, nada aconteceu
  applied_once       um ou mais membros têm a entrada, todos de acordo (mesmo contador)
  duplicated_effect  membros com contadores diferentes para o mesmo request_id - a dedup por
                     request_id só vale dentro do mandato de um primário; se ele caiu sem
                     repassar o pedido a ninguém e o cliente tentou de novo com um primário
                     novo, o novo trata como inédito (limitação conhecida, ver docs/plano-tp3.md)
Também reporta convergência das réplicas (contador final de cada membro vivo) e cruza o
resultado com o que o cliente recebeu (ex.: "UNKNOWN, mas applied_once" é o caso normal de uma
queda durante a propagação - o cliente só não teve confirmação a tempo).
"""
import glob
import json
import os
import sys
from collections import defaultdict


def read_jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def rid(e):
    r = e.get("request_id")
    return None if r is None else (r["client_id"], r["seq"])


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(2)
    out = sys.argv[1].rstrip("/")

    sync_paths = sorted(glob.glob(os.path.join(out, "sync-*.jsonl")))
    store_paths = sorted(glob.glob(os.path.join(out, "store-log", "store-*.log")))
    if not store_paths:
        store_paths = sorted(glob.glob(os.path.join(out, "store-*.log")))

    # --- o que o cliente recebeu, via o STORE_RESULT que o nó do Sync registra em enter()
    client_result = {}
    for path in sync_paths:
        for e in read_jsonl(path):
            if e.get("event") != "STORE_RESULT":
                continue
            r = rid(e)
            if r is not None:
                client_result[r] = {"status": e.get("status"), "seq": e.get("seq"), "counter": e.get("counter")}

    if not sync_paths:
        print("sem sync-*.jsonl em " + out + " (rodada sem STORE_ENABLED=true?)")

    # --- o que de fato está em cada membro do Store
    per_node_entries = {}   # nome do membro -> [entradas]
    by_request = defaultdict(list)  # request_id -> [(membro, epoch, seq, counter_after)]
    for path in store_paths:
        name = os.path.basename(path).replace(".log", "")
        entries = read_jsonl(path)
        per_node_entries[name] = entries
        for e in entries:
            if not e.get("committed"):
                continue
            r = rid(e)
            if r is not None:
                by_request[r].append((name, e.get("epoch"), e.get("seq"), e.get("counter_after")))

    if not store_paths:
        print("sem store-*.log em " + out + " (STORE_LOG_DIR não configurado, ou rodada local sem persistência)")

    # --- classificação por request_id
    all_ids = set(client_result) | set(by_request)
    counts = defaultdict(int)
    cross = defaultdict(int)
    duplicated = []
    for r in sorted(all_ids):
        applied = by_request.get(r, [])
        counters = {c for (_, _, _, c) in applied}
        if not applied:
            cls = "not_applied"
        elif len(counters) == 1:
            cls = "applied_once"
        else:
            cls = "duplicated_effect"
            duplicated.append((r, applied))
        counts[cls] += 1
        status = (client_result.get(r) or {}).get("status", "sem_registro")
        cross[(status, cls)] += 1

    # --- convergência: contador final (maior seq) de cada membro que tem log
    final_counter = {}
    for name, entries in per_node_entries.items():
        committed = [e for e in entries if e.get("committed")]
        if committed:
            final_counter[name] = max(committed, key=lambda e: e["seq"])["counter_after"]
    converged = len(set(final_counter.values())) <= 1

    print(f"== Cluster Store: {out} ==")
    print(f"request_id observados: {len(all_ids)} (clientes: {len(client_result)}, aplicados em algum membro: {len(by_request)})")
    for cls in ("applied_once", "not_applied", "duplicated_effect"):
        print(f"  {cls}: {counts.get(cls, 0)}")
    print("cruzamento (o que o cliente recebeu) x (o que de fato aconteceu):")
    for (status, cls), n in sorted(cross.items()):
        print(f"  cliente={status or 'sem_registro'} + {cls}: {n}")
    print("contador final por membro: " + (", ".join(f"{n}={c}" for n, c in sorted(final_counter.items())) or "(sem logs persistidos)"))
    print("réplicas convergiram: " + ("sim" if converged else "não"))
    if duplicated:
        print(f"\nATENÇÃO: {len(duplicated)} request_id com efeito duplicado (contadores divergentes entre membros):")
        for r, applied in duplicated[:10]:
            print(f"  {r}: " + ", ".join(f"{n}(epoca={e},seq={s},contador={c})" for n, e, s, c in applied))

    # --- contrato mínimo: nenhum COMMITTED pode corresponder a not_applied (bug grave: o
    # cliente teve confirmação de algo que não está em nenhum log)
    broken = [r for r in all_ids
              if (client_result.get(r) or {}).get("status") == "COMMITTED" and not by_request.get(r)]
    if broken:
        print(f"\nFALHA: {len(broken)} request_id com COMMITTED para o cliente mas ausentes de todo log: {broken[:10]}")
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
