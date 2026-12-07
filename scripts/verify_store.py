#!/usr/bin/env python3
"""Verificador do Cluster Store (TP3, trilha A1) a partir dos logs de uma rodada.

uso: scripts/verify_store.py logs/<overlay>/<rep>

Le sync-*.jsonl (evento STORE_RESULT: o que o cliente, via o no do Sync, recebeu do Store -
COMMITTED ou UNKNOWN) e <out>/store-log/store-*.log (o log persistido de cada membro, apontado
por STORE_LOG_DIR; num cluster k8s, copie antes: kubectl -n maekawa cp store-0:/data/store-0.log
<out>/store-log/store-0.log).

Classifica cada request_id (o que o cliente recebeu x o que de fato esta nos logs):
  aplicado_uma_vez   exatamente uma entrada INCR committed, em um ou mais membros (mesma seq)
  aplicado_mais_de_uma_vez   o mesmo request_id em seqs diferentes: efeito duplicado (ERRO)
  nao_aplicado       nenhum membro tem a entrada e todos os logs estao presentes
  desconhecido       nenhum membro tem a entrada, mas falta o log de algum membro: nao se pode
                     afirmar que nao foi aplicado (situacao ainda desconhecida)

Falha (exit 1) so no caso grave: COMMITTED para o cliente sem nenhuma entrada em nenhum log.
Tambem reporta convergencia (contador final de cada membro com log) e o contador de R.
"""
import glob
import json
import os
import sys
from collections import defaultdict

INCR = "INCR"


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


def counter_of(entries):
    """Contador de R = INCR committed no prefixo contiguo (mesma regra do ReplicationLog)."""
    c = 0
    for e in sorted(entries, key=lambda x: x["seq"]):
        if not e.get("committed"):
            break
        if e.get("op") == INCR:
            c += 1
    return c


def analyze(out):
    out = out.rstrip("/")
    sync_paths = sorted(glob.glob(os.path.join(out, "sync-*.jsonl")))
    store_paths = sorted(glob.glob(os.path.join(out, "store-log", "store-*.log")))
    if not store_paths:
        store_paths = sorted(glob.glob(os.path.join(out, "store-*.log")))

    client_result = {}
    attempts_total = 0
    for path in sync_paths:
        for e in read_jsonl(path):
            if e.get("event") != "STORE_RESULT":
                continue
            r = rid(e)
            if r is not None:
                client_result[r] = {"status": e.get("status"), "seq": e.get("seq"), "counter": e.get("counter")}

    per_member = {}
    by_request = defaultdict(list)  # rid -> [(membro, seq, epoch)]
    for path in store_paths:
        name = os.path.basename(path).replace(".log", "")
        entries = read_jsonl(path)
        per_member[name] = entries
        for e in entries:
            if not e.get("committed") or e.get("op") != INCR:
                continue
            r = rid(e)
            if r is not None:
                by_request[r].append((name, e["seq"], e.get("epoch")))

    expected_members = int(os.environ.get("STORE_MEMBERS", "3"))
    members_missing = max(0, expected_members - len(per_member))

    all_ids = set(client_result) | set(by_request)
    counts = defaultdict(int)
    cross = defaultdict(int)
    duplicated = []
    for r in sorted(all_ids):
        applied = by_request.get(r, [])
        seqs = {s for (_, s, _) in applied}
        if applied and len(seqs) == 1:
            cls = "aplicado_uma_vez"
        elif applied:
            cls = "aplicado_mais_de_uma_vez"
            duplicated.append((r, applied))
        elif members_missing == 0:
            cls = "nao_aplicado"
        else:
            cls = "desconhecido"
        counts[cls] += 1
        status = (client_result.get(r) or {}).get("status", "sem_registro")
        cross[(status, cls)] += 1

    final_counter = {n: counter_of(es) for n, es in per_member.items() if es}
    converged = len(set(final_counter.values())) <= 1
    recovered = max(final_counter.values()) if final_counter else 0
    broken = [r for r in all_ids
              if (client_result.get(r) or {}).get("status") == "COMMITTED" and not by_request.get(r)]

    for r in client_result.values():
        attempts_total += 0
    return {
        "dir": out,
        "requests_observed": len(all_ids),
        "client_results": len(client_result),
        "classes": dict(counts),
        "cross": {f"{s}|{c}": n for (s, c), n in cross.items()},
        "final_counter": final_counter,
        "converged": converged,
        "recovered_counter": recovered,
        "members_missing": members_missing,
        "duplicated": [(r, a) for r, a in duplicated],
        "broken": broken,
    }


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(2)
    a = analyze(sys.argv[1])
    print(f"== Cluster Store: {a['dir']} ==")
    print(f"request_id observados: {a['requests_observed']} (com resultado no cliente: {a['client_results']})")
    for cls in ("aplicado_uma_vez", "aplicado_mais_de_uma_vez", "nao_aplicado", "desconhecido"):
        print(f"  {cls}: {a['classes'].get(cls, 0)}")
    print("cruzamento (cliente | logs):")
    for k, n in sorted(a["cross"].items()):
        print(f"  {k}: {n}")
    print("contador final por membro: " + (", ".join(f"{n}={c}" for n, c in sorted(a["final_counter"].items()))
                                          or "(sem logs persistidos)"))
    print("replicas convergiram: " + ("sim" if a["converged"] else "nao"))
    if a["members_missing"]:
        print(f"ATENCAO: {a['members_missing']} membro(s) sem log: resultados 'desconhecido' podem existir")
    if a["duplicated"]:
        print(f"\nATENCAO: {len(a['duplicated'])} request_id com efeito duplicado:")
        for r, applied in a["duplicated"][:10]:
            print(f"  {r}: " + ", ".join(f"{n}(seq={s},epoca={e})" for n, s, e in applied))
    if a["broken"]:
        print(f"\nFALHA: {len(a['broken'])} request_id com COMMITTED para o cliente mas ausentes de todo log: {a['broken'][:10]}")
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
