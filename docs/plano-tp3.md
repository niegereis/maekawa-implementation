# TP3 — Cluster Store com primário e backups (A1), família F2

Diagramas: [arquitetura](arquitetura-tp3.excalidraw) · [fluxo de uma escrita](fluxo-tp3.excalidraw) · [falhas F2 e eleição](falhas-eleicao-tp3.excalidraw) (abrir em excalidraw.com).

Trilha A1 (primário e backups, intermediário) + família de falha F2 (elemento do Cluster Store). O Cluster
Sync (Maekawa, 7 nós) e os clientes do TP2 são reaproveitados sem mudança de protocolo de sincronização; o
`sleep` da seção crítica virou `StoreClient.write`.

## 1. O que muda no código existente

`Node.enter(id)` faz `storeClient.write(id, "INCR")` (ativo com `STORE_ENABLED=true`). O nó do Sync só responde
`COMMITTED` ao cliente quando o Store confirmar. Cada `STORE_RESULT` registra status, número de tentativas
(`attempts`) e latência ponta a ponta (`latency_ms`).

## 2. Cluster Store

3 processos independentes (`store-0..store-2`), StatefulSet no k8s, TCP próprio (`StoreMessage`, separado do
Maekawa). Estado de R: **log** indexado por `seq`, com `epoch`, `request_id`, `op` e `committed`. R é o contador
de `INCR` committed no prefixo contíguo do log.

**Contrato de COMMITTED.** O primário só responde `COMMITTED` depois de `confirmNeeded` membros persistirem a
entrada (fsync em arquivo append-only). Com `STORE_CONFIRM=quorum` (padrão) são 2 de 3; com `all`, 3 de 3.
Se o quórum não fecha em 3 s, responde `UNKNOWN`: pode ter sido aplicado (em algum backup) ou não. Por isso o
cliente pode reenviar com o mesmo `request_id` e a deduplicação garante um único efeito.

**Dedup.** Antes de abrir uma entrada, o primário procura o `request_id` no log. Se já está committed, devolve
o resultado salvo. Entradas pendentes de um pedido em andamento bloqueiam novas escritas até confirmar.

**Leitura.** `GET /read` lê o estado local de um membro (contador, seq, época) e **não** consulta quorum: pode
estar atrasada em relação à última `COMMITTED`. Não há leitura linearizável (fora do escopo da A1; a A3 trataria
isso com quóruns de leitura).

## 3. Eleição, sincronização e catch-up

- **Épocas** (`epoch`) só crescem (fencing). Mensagem de época menor é ignorada; primário destituído aborta
  escrita pendente e sincronização em curso (`STORE_DEPOSED`).
- **Heartbeat** (300 ms) carrega a época, o último seq e a época da última entrada do primário. Um backup que
  difere (ou tem lacuna no log) pede o log com `LOG_REQUEST("catchup")` e reconcilia.
- **Eleição.** Quem fica `ELECTION_TIMEOUT` (3 s + 300 ms × pid) sem ouvir o primário propõe `(época+1, última
  época, último seq)`. Vota a favor quem tem log no máximo tão atualizado (compara **época da última entrada**,
  depois seq). Não se elege pelo menor ID, que o enunciado marca como recuperação incorreta.
- **Sincronização do novo primário.** Com a maioria de votos, promove-se e pede o log (`LOG_REQUEST("sync")`)
  a quem responder. Com 3 membros, o primário e um outro já cobrem todo COMMITTED anterior (dois de três
  sempre se intersectam). `ReplicationLog.merge` escolhe, por seq, a entrada de maior época e converte em
  `NOOP` qualquer `request_id` duplicado, para que o efeito seja aplicado uma só vez. O resultado vai a todos
  (`LOG_PUSH`); quando dois membros o reconciliam (`LOG_PUSH_ACK`), a sincronização termina
  (`STORE_SYNC_DONE`) e as escritas são aceitas.
- **Bloqueio.** Um nó sozinho não sincroniza: não conhece o estado comprometido. Fica
  `primário bloqueado` e responde `UNKNOWN` até outro membro voltar. Isso é o "bloqueio explicitamente
  observado" do enunciado.
- **Reconciliação** (`ReplicationLog.reconcile`): entradas diferentes das do líder são substituídas a partir da
  primeira diferença, e entradas de época antiga além do fim do líder são descartadas. O arquivo do membro é
  reescrito atomicamente.
- **Primário que volta.** Um primário que cai e volta ainda se acha primário: volta bloqueado, sincroniza com
  quórum (o que falha se já houver primário mais novo) e é destituído pelo heartbeat do novo primário.

## 4. Família de falha F2 e queda de backup

`StoreNode.armFault`/`crashNow`, expostos por `StoreHttp` (`POST /fault`, `/crash`, `/revive`, `/chance`):

1. **Ocioso** (`idle`): cai sem escrita em andamento.
2. **Recebido, sem confirmar** (`received_unconfirmed`): cai ao receber o `WRITE`, antes de abrir a entrada.
3. **Durante a propagação** (`during_propagation`): manda `REPLICATE` e cai antes de processar os `ACK`.
   Um ou os dois backups podem ter aplicado; o cliente recebe `UNKNOWN`.

Queda de **backup** é um cenário à parte (`backup_crash`): com quórum, as escritas seguem; ao voltar, o backup
faz catch-up pelo heartbeat. Com `STORE_CONFIRM=all`, as escritas viram `UNKNOWN` enquanto ele está caído
(`backup_crash_all`).

## 5. Experimentos e verificador

- `scripts/store-campaign.sh [REPS]`: para cada cenário (`normal`, `idle`, `received_unconfirmed`,
  `during_propagation`, `backup_crash`, `backup_crash_all`) roda `local-run.sh` com 7 clientes × 30 pedidos e
  injeta a falha pela API HTTP no momento certo (primário descoberto em `/status`); reviver após 5 s. Saída em
  `logs/campaign/<cenário>/<rep>` e resumo em `logs/campaign/resumo.md`.
- `scripts/verify_store.py <rodada>`: classifica cada `request_id` em `aplicado_uma_vez`,
  `aplicado_mais_de_uma_vez` (efeito duplicado), `nao_aplicado` ou `desconhecido` (falta log de algum membro).
  Falha só se um `COMMITTED` ao cliente não estiver em nenhum log.
- `scripts/store_metrics.py <campanha>`: tempo sem atender pedidos (último `COMMITTED` antes da queda ao primeiro
  depois), tempo de recuperação (queda à primeira escrita confirmada pelo Store), promoção, tempo de
  sincronização, reenvios, latência p50/p95, repetições de efeito, COMMITTED perdidos do estado recuperado e
  convergência. Agrega por cenário com mediana.

Resultados: ver `logs/campaign/resumo.md` (3 repetições por cenário, 210 pedidos por rodada).

## 6. Painel (aba "TP3")

`viz/index.html` mostra, por membro, papel (primário / primário sincronizando / primário bloqueado / backup /
caído), época, contador, último seq e modo de confirmação. Também mostra a **linha do tempo** do experimento
(eventos `STORE_*` dos três membros, em ordem de tempo) e a **tabela do log de R** do primário. Os dados vêm de
`/api/store/events` e `/api/store/log` do `viz/server.py`, que agregam as APIs de cada membro.

## 7. Estrutura

```
src/main/java/br/ufop/bcc362/maekawa/store/
  StoreMessage(.java|Type)   protocolo: WRITE, REPLICATE(_ACK), COMMITTED, UNKNOWN, HEARTBEAT, ELECTION(_ACK/_NACK),
                             PROMOTE, LOG_REQUEST, LOG_STATE, LOG_PUSH(_ACK), REDIRECT
  ReplicationLog.java        log por seq, merge (promoção), reconcile (seguir o líder), dedup, contador
  Persistence(.java|FileAppendPersistence) append com fsync e reescrita atômica
  StoreNode.java             primário/backup, dedup, confirmação, eleição, sincronização, catch-up, eventos
  StoreClient.java           usado pelo nó do Sync; segue REDIRECT e conta tentativas
  StoreHttp.java             /status /read /log /events /fault /crash /revive /chance
src/test/java/.../store/     StoreNodeTest (cenários de falha e troca), ReplicationLogTest (merge e reconcile)
k8s/base/store-statefulset.yaml   StatefulSet store (3) + Service headless, portas 7400/7500
scripts/verify_store.py · store_metrics.py · store-campaign.sh
docs/plano-tp3.md            este arquivo
```

## 8. Status

1. ✅ Mensagens e log do Store.
2. ✅ Primário/backups com dedup, confirmação por quórum ou por todos (`STORE_CONFIRM`).
3. ✅ `StoreClient` em `Node.enter()`, com reenvio pelo mesmo `request_id`.
4. ✅ Épocas, eleição pelo log mais completo, sincronização na promoção e fencing.
5. ✅ Catch-up de backups e reconciliação do primário que volta.
6. ✅ F2 nos três momentos e queda de backup, com campanha e métricas.
7. ✅ Leitura local documentada (`/read`).
8. ✅ Verificador com as quatro classes e métricas de tempo.
9. ✅ Painel com linha do tempo e log de R.
10. ✅ Testes: 66 testes passando (`mvn -q test`).
11. Pendente: apresentação (10 a 15 slides), fora do escopo desta etapa.
