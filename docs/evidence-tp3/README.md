# Evidência da campanha do Cluster Store (TP3)

Cópia dos logs selecionados da campanha `scripts/store-campaign.sh 3`, feita com a versão deste commit. Os números estão em [`resumo.md`](resumo.md).

## O que tem em cada rodada

Cada rodada está em `<cenário>/<repetição>/`:

- `verify.txt`: saída de `scripts/verify_store.py` (classes por pedido, cruzamento com `COMMITTED`, contador final por membro, convergência);
- `store-log/store-N.log`: log persistido de cada membro (entradas com época, seq, `request_id`, operação, contador e se estão confirmadas);
- `store-N.jsonl`: eventos `STORE_*` de cada membro (queda, eleição, promoção, sincronização, `STORE_DEPOSED`, ...).

Os logs completos (`sync-*.jsonl`, `client-*.jsonl`, `observer.jsonl`) estão só nas rodadas `normal/1`, `during_propagation/1` e `backup_crash_all/1`. Os demais ficaram de fora porque somariam cerca de 28 MB. Eles são gerados de novo pela campanha, em `logs/campaign/`, que está no `.gitignore`.

`<cenário>.run.log` é a saída do `local-run.sh` de cada rodada do cenário.

## Como reproduzir

```bash
scripts/store-campaign.sh 3            # gera logs/campaign/ (todos os cenários, 3 repetições)
scripts/store_metrics.py logs/campaign # gera logs/campaign/resumo.md
scripts/verify_store.py logs/campaign/normal/1
```

## Resultado em uma linha por cenário

| cenário | COMMITTED / pedidos (3 rodadas) | `UNKNOWN` | repetições de efeito | perdidos | convergiu |
|---|---|---|---|---|---|
| normal | 630 / 630 | 0 | 0 | 0 | sim |
| idle | 630 / 630 | 0 | 0 | 0 | sim |
| received_unconfirmed | 630 / 630 | 0 | 0 | 0 | sim |
| during_propagation | 630 / 630 | 0 | 0 | 0 | sim |
| backup_crash | 630 / 630 | 0 | 0 | 0 | sim |
| backup_crash_all | 530 / 630 | 100 | 0 | 0 | sim |

Os `UNKNOWN` em `backup_crash_all` são esperados: com confirmação de 3 de 3 e um backup caído, as escritas param. O contador final de 178 é coerente: 177 confirmados mais um `UNKNOWN` que foi aplicado.
