# TP3 — Plano: Cluster Store com primário e backups (A1), falha F2

Diagramas: [arquitetura](arquitetura-tp3.excalidraw) · [fluxo de uma escrita](fluxo-tp3.excalidraw) (abrir em excalidraw.com).

Trilha A1 (primário e backups, intermediário) + família de falha F2 (elemento do Cluster Store).
Cluster Sync (Maekawa, 7 nós) e clientes do TP2 são reaproveitados sem mudança de protocolo de
sincronização; muda só o que acontece dentro da seção crítica.

## 1. O que muda no código existente

`Node.enter(id)` ([Node.java:132](../src/main/java/br/ufop/bcc362/maekawa/node/Node.java:132)) hoje faz
`Thread.sleep(ms)` entre BEGIN e END. Isso vira uma chamada real:

```java
StoreResult r = storeClient.write(id, op);   // bloqueia até COMMITTED, REJECTED ou timeout
```

O resto do fluxo (`acquire` → `enter` → `release` → `COMMITTED` ao cliente em
[Node.java:216-230](../src/main/java/br/ufop/bcc362/maekawa/node/Node.java:216)) não muda: o nó do Sync só
responde `COMMITTED` ao cliente quando o Store confirmar, e explica ao verificador a diferença entre
"autorizado pelo Sync" e "aplicado no Store".

## 2. Cluster Store (novo subsistema)

3 processos independentes (`store-0` primário inicial, `store-1`, `store-2` backups), nova
StatefulSet/Deployment no k8s, nova comunicação TCP — reaproveitar `Transport`/`TcpTransport` do TP2 como
base, mensagens novas (`MessageType` próprio do Store, não misturar com Maekawa).

Estado de R: contador + log append-only de operações aplicadas, indexado por `request_id`. Deduplicação
no caminho de atualização: se `request_id` já está no log, responde o resultado já registrado em vez de
aplicar de novo.

Qualquer nó do Sync pode contatar qualquer endpoint do Store. Se não for o primário, responde
`REDIRECT(primary_addr, epoch)`; o chamador segue o redirecionamento (ou falha após N tentativas, response
`UNKNOWN`).

Fluxo de escrita no primário:
1. recebe `WRITE(request_id, op)`
2. dedup: se já aplicado, responde o resultado cacheado
3. atribui `(epoch, seq)` à entrada
4. propaga `REPLICATE(entry)` aos 2 backups
5. aguarda confirmação conforme o critério declarado — **proposta: maioria (2 de 3, incluindo o
   primário) com persistência local (fsync em arquivo append-only) antes de cada ACK**
6. aplica localmente, responde `COMMITTED`; se o quórum não fechar a tempo, responde `UNKNOWN` (não
   necessariamente rejeitado — pode ter sido aplicado e a resposta é que se perdeu)

Declarar esse critério explicitamente no README/slides é parte da nota (contrato de `COMMITTED`).

## 3. Eleição / promoção na queda do primário

- Números de época (`epoch`); toda entrada do log carrega a época em que foi escrita.
- Promoção: entre os backups vivos, vence quem tiver `(epoch, last_committed_seq)` maior — **não** o de
  menor ID, que o enunciado marca explicitamente como recuperação incorreta.
- Fencing: o primário antigo que volta a escrever com época velha é rejeitado pelos backups
  (`epoch` da mensagem < `epoch` conhecida → `STALE_PRIMARY`).
- A decisão de promoção pode usar o Sync do TP2 para serializar (quem detecta a queda primeiro dispara a
  promoção), mas essa autorização não substitui a transferência de estado: o novo primário só assume
  depois de confirmar que tem o log mais atualizado entre os vivos.

## 4. Família de falha F2 — os três momentos

1. **Sem operação em andamento** — matar um backup; depois matar o primário, comparar os dois casos.
2. **Após receber o pedido, antes da confirmação** — hook que interrompe o primário logo após o passo 2
   (dedup check) e antes do passo 4 (propagação).
3. **Durante a escrita ou propagação** — hook que interrompe o primário no meio do envio aos 2 backups
   (ex.: derruba depois de mandar `REPLICATE` a um backup só).

Implementar os hooks como uma variável de ambiente (`FAULT_POINT=idle|pre_confirm|mid_replicate`) e um
sinal/endpoint de controle, no mesmo espírito do `SYNC_ENABLED` do TP2 — documentar os overlays novos em
`k8s/overlays/store-f2-*`.

## 5. Verificador

Estender `scripts/verify.py` (ou novo `scripts/verify_store.py`) para:
- ler o log do Store (request_id, época/versão, estado final de cada entrada);
- ler as respostas que os clientes receberam (`COMMITTED`/`UNKNOWN`/timeout);
- classificar cada pedido: aplicado uma vez, aplicado mais de uma vez (bug de dedup), não aplicado, ou
  situação desconhecida;
- comparar a lista de confirmados pelo cliente com o histórico reconstruído do Store e apontar perdas.

## 6. Entregáveis / estrutura de pastas sugerida

```
src/main/java/br/ufop/bcc362/maekawa/store/
  StoreMessage.java, StoreMessageType.java   protocolo do Store (WRITE, REPLICATE, REPLICATE_ACK,
                                              COMMITTED, REDIRECT, PROMOTE, STALE_PRIMARY)
  ReplicationLog.java                        log append-only indexado por request_id, com epoch/seq
  StoreNode.java                             papel primário/backup, dedup, propagação, promoção
  StoreClient.java                           usado pelo Node do Sync para escrever em R
k8s/base/store/                              StatefulSet store (3), Service headless
k8s/overlays/store-f2-idle|pre-confirm|mid-replicate/
scripts/verify_store.py
docs/protocolo-tp3.md                        contrato de COMMITTED, critério de confirmação, diagrama
```

## 7. Ordem de implementação sugerida

1. ✅ Mensagens e `ReplicationLog` do Store (sem falha, sem eleição; primário fixo = store-0) —
   [`store/StoreMessage.java`](../src/main/java/br/ufop/bcc362/maekawa/store/StoreMessage.java),
   [`store/ReplicationLog.java`](../src/main/java/br/ufop/bcc362/maekawa/store/ReplicationLog.java).
2. ✅ `StoreNode`/`StoreClient` funcionando local (sem k8s): escreve, propaga, confirma por maioria,
   dedup — [`store/StoreNode.java`](../src/main/java/br/ufop/bcc362/maekawa/store/StoreNode.java),
   testado em [`StoreNodeTest`](../src/test/java/br/ufop/bcc362/maekawa/store/StoreNodeTest.java).
   Persistência local já existe (`FileAppendPersistence`, append-only com fsync), mas sem disco por
   padrão — é opt-in via `STORE_LOG_DIR`.
3. ✅ `StoreClient` plugado em `Node.enter()` no lugar do `Thread.sleep`
   ([`node/Node.java`](../src/main/java/br/ufop/bcc362/maekawa/node/Node.java)), condicionado a
   `STORE_ENABLED=true` — sem isso o nó se comporta exatamente como no TP2 (nada quebrou).
   `StoreTcpTransport` e o `ROLE=store` do `Main.java` já existem para rodar local/kind, mas ainda
   **não foram testados fim a fim via TCP/k8s** — só a via em memória (`StoreNodeTest`).
4. Épocas + promoção automática quando o primário cai.
5. Hooks de falha nos 3 momentos de F2.
6. Overlays k8s + adaptar `scripts/run-experiment.sh`/`run-suite.sh` para o cenário de Store.
7. `verify_store.py` + métricas do enunciado (tempo sem atender, tempo de recuperação, latência
   mediana/p95, repetições de efeito).
8. `docs/protocolo-tp3.md`, atualizar README, montar os slides (10–15).
