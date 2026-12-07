#!/usr/bin/env python3
"""Metricas da campanha do Cluster Store (TP3, A1), por rodada e agregadas por cenario.

uso: scripts/store_metrics.py logs/campaign          # todas as rodadas <cenario>/<rep>
     scripts/store_metrics.py logs/campaign/idle/1   # uma rodada

Por rodada (fontes: sync-*.jsonl = STORE_RESULT do cliente; store-*.jsonl = eventos STORE_*;
store-log/ = log persistido de cada membro, via verify_store):
  pedidos / COMMITTED / UNKNOWN       o que o cliente recebeu
  reenvios                            soma de (tentativas WRITE - 1) por pedido
  latencia p50 / p95 (ms)             do pedido, ponta a ponta no no do Sync
  sem_atender_ms                      ultimo COMMITTED antes da queda -> primeiro COMMITTED depois
  recuperacao_ms                      queda -> primeira escrita confirmada pelo Store
  promocao_ms                         queda -> primeiro STORE_PROMOTED (so quando ha troca de primario)
  sync_ms                             tempo de sincronizacao do novo primario (STORE_SYNC_DONE)
  repeticoes_de_efeito                pedidos aplicados mais de uma vez (deve ser 0)
  perdidos_do_estado_recuperado       COMMITTED ao cliente que nao estao no estado do membro mais completo
  convergiu                           contador final igual nas replicas
Agregado por cenario: mediana dos tempos e soma dos contadores. Escreve tambem resumo.md na raiz.
"""
import glob
import json
import os
import statistics
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import verify_store  # noqa: E402


def parse_ts(s):
    return datetime.fromisoformat(s).timestamp() * 1000.0


def jsonl(paths):
    out = []
    for p in paths:
        out.extend(verify_store.read_jsonl(p))
    return out


def pct(values, q):
    if not values:
        return None
    values = sorted(values)
    k = max(0, min(len(values) - 1, round(q * (len(values) - 1))))
    return values[k]


def run_metrics(d):
    d = d.rstrip("/")
    a = verify_store.analyze(d)
    results = [e for e in jsonl(sorted(glob.glob(os.path.join(d, "sync-*.jsonl"))))
               if e.get("event") == "STORE_RESULT"]
    store_events = jsonl(sorted(glob.glob(os.path.join(d, "store-*.jsonl"))))
    store_events = [e for e in store_events if e.get("event", "").startswith("STORE_")]

    committed = [r for r in results if r.get("status") == "COMMITTED"]
    unknown = [r for r in results if r.get("status") == "UNKNOWN"]
    retries = sum(max(0, int(r.get("attempts", 1)) - 1) for r in results)
    lat = [float(r["latency_ms"]) for r in results if r.get("latency_ms") is not None]

    crashes = sorted(parse_ts(e["wall_clock"]) for e in store_events if e["event"] == "STORE_CRASH")
    t_fault = crashes[0] if crashes else None
    commit_ts = sorted(parse_ts(r["wall_clock"]) for r in committed if r.get("wall_clock"))

    sem_atender = recuperacao = promocao = sync_ms = None
    if t_fault is not None:
        before = [t for t in commit_ts if t <= t_fault]
        after = [t for t in commit_ts if t > t_fault]
        if before and after:
            sem_atender = after[0] - before[-1]
        store_commits = sorted(parse_ts(e["wall_clock"]) for e in store_events
                               if e["event"] == "STORE_COMMIT" and parse_ts(e["wall_clock"]) > t_fault)
        if store_commits:
            recuperacao = store_commits[0] - t_fault
        promos = sorted(parse_ts(e["wall_clock"]) for e in store_events
                        if e["event"] == "STORE_PROMOTED" and parse_ts(e["wall_clock"]) > t_fault)
        if promos:
            promocao = promos[0] - t_fault
        syncs = [e for e in store_events if e["event"] == "STORE_SYNC_DONE"
                 and parse_ts(e["wall_clock"]) > t_fault]
        if syncs:
            sync_ms = syncs[0].get("sync_ms")

    # COMMITTED ao cliente que nao esta no estado do membro mais completo
    lost = None
    if a["final_counter"]:
        best = max(a["final_counter"], key=lambda n: a["final_counter"][n])
        logs = {os.path.basename(p).replace(".log", ""): p
                for p in glob.glob(os.path.join(d, "store-log", "store-*.log"))}
        present = set()
        if best in logs:
            for e in verify_store.read_jsonl(logs[best]):
                if e.get("committed") and e.get("op") == verify_store.INCR and e.get("request_id"):
                    present.add((e["request_id"]["client_id"], e["request_id"]["seq"]))
        lost = sum(1 for r in committed if (r.get("request_id") or {}) and
                   (r["request_id"]["client_id"], r["request_id"]["seq"]) not in present)

    return {
        "rodada": os.path.relpath(d),
        "pedidos": len(results),
        "committed": len(committed),
        "unknown": len(unknown),
        "reenvios": retries,
        "latencia_p50_ms": round(pct(lat, 0.5), 1) if lat else None,
        "latencia_p95_ms": round(pct(lat, 0.95), 1) if lat else None,
        "sem_atender_ms": round(sem_atender) if sem_atender is not None else None,
        "recuperacao_ms": round(recuperacao) if recuperacao is not None else None,
        "promocao_ms": round(promocao) if promocao is not None else None,
        "sync_ms": sync_ms,
        "repeticoes_de_efeito": a["classes"].get("aplicado_mais_de_uma_vez", 0),
        "perdidos_do_estado_recuperado": lost,
        "convergiu": a["converged"],
        "contador_recuperado": a["recovered_counter"],
    }


COLS = ["pedidos", "committed", "unknown", "reenvios", "latencia_p50_ms", "latencia_p95_ms",
        "sem_atender_ms", "recuperacao_ms", "promocao_ms", "sync_ms", "repeticoes_de_efeito",
        "perdidos_do_estado_recuperado", "convergiu", "contador_recuperado"]


def fmt(v):
    if v is None:
        return "-"
    if isinstance(v, bool):
        return "sim" if v else "nao"
    return str(v)


def table(rows, first):
    head = "| " + first + " | " + " | ".join(COLS) + " |"
    sep = "|" + "---|" * (len(COLS) + 1)
    body = ["| " + str(r[first]) + " | " + " | ".join(fmt(r.get(c)) for c in COLS) + " |" for r in rows]
    return "\n".join([head, sep] + body)


def aggregate(rows_by_scen):
    out = []
    for scen, rows in rows_by_scen.items():
        agg = {"cenario": scen, "reps": len(rows)}
        for c in COLS:
            vals = [r[c] for r in rows if r.get(c) is not None and not isinstance(r.get(c), bool)]
            if c in ("convergiu",):
                agg[c] = all(r[c] for r in rows)
            elif c in ("repeticoes_de_efeito", "perdidos_do_estado_recuperado", "reenvios",
                       "pedidos", "committed", "unknown"):
                agg[c] = sum(vals) if vals else None
            else:
                agg[c] = round(statistics.median(vals)) if vals else None
        out.append(agg)
    return out


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(2)
    root = sys.argv[1].rstrip("/")
    if os.path.exists(os.path.join(root, "sync-0.jsonl")) or os.path.isdir(os.path.join(root, "store-log")):
        print(json.dumps(run_metrics(root), ensure_ascii=False, indent=2))
        return
    runs = sorted(glob.glob(os.path.join(root, "*", "*", "")))
    rows = []
    by_scen = {}
    for d in runs:
        r = run_metrics(d)
        scen = os.path.basename(os.path.dirname(d.rstrip("/")))
        r["cenario"] = scen
        rows.append(r)
        by_scen.setdefault(scen, []).append(r)
    if not rows:
        print(f"nenhuma rodada em {root}/<cenario>/<rep>")
        sys.exit(1)
    lines = ["# Campanha do Cluster Store (TP3, A1, F2)", "", "## Por rodada", ""]
    lines.append("| rodada | " + " | ".join(COLS) + " |")
    lines.append("|" + "---|" * (len(COLS) + 1))
    for r in rows:
        lines.append("| " + r["rodada"] + " | " + " | ".join(fmt(r.get(c)) for c in COLS) + " |")
    lines += ["", "## Agregado por cenario (mediana dos tempos; soma dos contadores)", ""]
    agg = aggregate(by_scen)
    lines.append("| cenario | reps | " + " | ".join(COLS) + " |")
    lines.append("|" + "---|" * (len(COLS) + 2))
    for r in agg:
        lines.append("| " + r["cenario"] + " | " + str(r["reps"]) + " | " + " | ".join(fmt(r.get(c)) for c in COLS) + " |")
    text = "\n".join(lines) + "\n"
    with open(os.path.join(root, "resumo.md"), "w", encoding="utf-8") as f:
        f.write(text)
    print(text)


if __name__ == "__main__":
    main()
