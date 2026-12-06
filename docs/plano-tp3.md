# TP3 — Plano: Cluster Store com primário e backups (A1), falha F2

Diagramas: [arquitetura](arquitetura-tp3.excalidraw) · [fluxo de uma escrita](fluxo-tp3.excalidraw) · [falhas F2 e eleição](falhas-eleicao-tp3.excalidraw) (abrir em excalidraw.com).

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

Implementado em [`StoreNode`](../src/main/java/br/ufop/bcc362/maekawa/store/StoreNode.java):

- **Números de época** (`epoch`, `AtomicLong`): só crescem (fencing). Toda entrada do log carrega a
  época em que foi escrita; toda mensagem de eleição/heartbeat carrega a época do remetente, e uma
  época menor que a conhecida é sempre ignorada.
- **Heartbeat**: o primário manda `HEARTBEAT(epoch)` a cada 300ms aos outros dois. Quem não é primário e
  fica `ELECTION_TIMEOUT` (3s + 300ms × pid, para não disputar todos ao mesmo tempo) sem ouvir o
  primário atual dispara uma eleição.
- **Eleição**: o candidato propõe `ELECTION(epoch atual + 1, meu último seq do log)` a todos. Quem
  recebe só vota a favor (`ELECTION_ACK`) se o candidato estiver **pelo menos tão atualizado quanto ele
  mesmo** (`seq do candidato >= meu seq`) — vence quem tem o log mais completo, **não** o de menor ID,
  que o enunciado marca explicitamente como recuperação incorreta. Quem tem dados mais completos que o
  candidato vota contra (`ELECTION_NACK`) e dispara a própria candidatura.
- Com a maioria de `ELECTION_ACK`, o candidato se promove e manda `PROMOTE(epoch)` a todos (inclusive a
  quem não votou nele), fechando a eleição mesmo para quem perdeu a `ELECTION`/`ELECTION_ACK` original.
- **Fencing**: o primário antigo que ainda está de pé mas foi destituído (recebeu `ELECTION`, `PROMOTE`
  ou um `HEARTBEAT` de época maior) aborta na hora qualquer escrita pendente como primário (completa
  com `UNKNOWN` em vez de arriscar um `COMMITTED` que a maioria nova não reconhece).
- **Limitação conhecida (documentada, não implementada)**: o novo primário não faz *catch-up* do log de
  quem foi primário antes dele. Se o antigo primário tinha replicado uma entrada para só 1 backup antes
  de cair (momento 3 de F2), essa entrada fica só nesse backup; se ele vira o novo primário, a entrada
  sobrevive; se o *outro* backup vira primário, a entrada entra em divergência (o `scripts/verify_store.py`
  reporta isso como `duplicated_effect`, não aborta a rodada). Resolver isso de verdade é escopo de A2/A3
  (migração de estado ou quorum completo na leitura) — fora do que a trilha A1 pede.

## 4. Família de falha F2 — os três momentos

Implementado em `StoreNode.armFault`/`crashNow` e exposto via [`StoreHttp`](../src/main/java/br/ufop/bcc362/maekawa/store/StoreHttp.java)
(`POST /fault`) e pelo painel (aba "TP3"):

1. **Ocioso** (`idle`) — `POST /fault {"point":"idle"}` (ou `/crash`) derruba o nó na hora, sem nenhuma
   escrita em andamento.
2. **Recebido, sem confirmar** (`received_unconfirmed`) — arma um gatilho de um tiro: a próxima vez que
   o primário receber um `WRITE` (depois de checar dedup, antes de abrir a entrada pendente ou replicar),
   cai sem responder nada ao cliente.
3. **Durante a propagação** (`during_propagation`) — arma outro gatilho: a próxima vez que o primário
   abrir uma entrada pendente, manda `REPLICATE` aos 2 backups e cai **antes** de processar os
   `REPLICATE_ACK`s — o cliente recebe `UNKNOWN`, mas um ou os dois backups já podem ter aplicado.

Além dos 3 momentos (disparo manual, para coordenar o instante exato do experimento), existe a variante
pedida à parte: **`POST /chance {"value": 0..1}`** (ou `STORE_CRASH_CHANCE` na subida) dá ao primário uma
chance de cair a cada `WRITE` que ele processa — útil para uma amostra grande de requisições sem
coordenar quando a falha acontece. `POST /revive` simula a volta do processo (zera o estado de falha;
é uma queda "soft": o processo continua vivo, só ignora toda mensagem enquanto `crashed=true` — não é um
`kill -9` real, então não precisa de *replay* de log ao voltar).

## 5. Verificador

[`scripts/verify_store.py`](../scripts/verify_store.py): lê `sync-*.jsonl` (evento `STORE_RESULT`, o que
o cliente recebeu via o nó do Sync) e `<out>/store-log/store-*.log` (o log append-only de cada membro,
`STORE_LOG_DIR`). Classifica cada `request_id` em `not_applied`, `applied_once` ou `duplicated_effect`,
cruza com o que o cliente recebeu (`COMMITTED`/`UNKNOWN`) e falha (`exit 1`) só no caso realmente grave:
um `COMMITTED` para o cliente sem nenhuma entrada em nenhum log. Também reporta se as réplicas convergiram
(mesmo contador final) — não é obrigatório que convirjam quando o teste força `during_propagation` sem
promoção subsequente que faça *catch-up* (ver limitação da seção 3).

Métricas de tempo (downtime, tempo de recuperação, latência p50/p95) não saem do log hoje: `StoreNode`
só registra os eventos de falha/eleição em `System.err` (texto, sem timestamp estruturado), não em
`EventLog`. Para medir, use o painel (timestamp de quando você aciona `/crash` até a aba TP3 mostrar outro
membro como "primário") ou cronometre pelo `client-i.jsonl` existente (quando o `COMMITTED` volta a
aparecer). Formalizar isso em log estruturado é a continuação natural, fora do que foi priorizado aqui.

## 6. Painel (aba "TP3")

A aba "TP3" do painel (`viz/index.html`, servida por `viz/server.py`) mostra os 3 membros do Store (nome,
primário/backup, época, contador, tamanho do log, se está caído e por quê) e os botões dos 3 momentos de
F2, "Cair agora", "Reviver" e o campo de chance por escrita. O servidor local (`viz/server.py`) repassa
`GET /api/store` e `POST /api/store/<i>/{fault,crash,revive,chance}` para a API HTTP de cada membro
(`StoreHttp`, porta `STORE_HTTP_PORT`, padrão 7500), do mesmo jeito que já repassa `/api/mode` ao
observador — `STORE_URLS` (3 URLs separadas por vírgula) configura os endereços; em `--k8s`,
`scripts/viz.sh` já abre um port-forward por pod (`pod/store-i`) automaticamente.

## 7. Estrutura de pastas

```
src/main/java/br/ufop/bcc362/maekawa/store/
  StoreMessage.java, StoreMessageType.java   protocolo (WRITE, REPLICATE, REPLICATE_ACK, COMMITTED,
                                              REDIRECT, UNKNOWN, HEARTBEAT, ELECTION(_ACK/_NACK), PROMOTE)
  ReplicationLog.java                        log append-only indexado por request_id, com epoch/seq
  StoreFaultPoint.java                       os 3 momentos de F2
  StoreNode.java                             primário/backup, dedup, propagação, eleição, falhas
  StoreClient.java                           usado pelo Node do Sync para escrever em R
  StoreHttp.java                             API de controle/observação (painel)
k8s/base/store-statefulset.yaml              StatefulSet store (3) + Service headless, portas 7400/7500
k8s/overlays/queda-store/                    STORE_ENABLED=true, falha disparada ao vivo pelo painel
k8s/overlays/queda-chance/                   STORE_CRASH_CHANCE=0.05 (variante probabilística)
scripts/verify_store.py
docs/plano-tp3.md                            este arquivo: contrato de COMMITTED, protocolo, limitações
```

## 8. Status

1. ✅ Mensagens e `ReplicationLog` do Store.
2. ✅ `StoreNode`/`StoreClient` locais (em memória e via `StoreTcpTransport`), com dedup e maioria —
   testado em [`StoreNodeTest`](../src/test/java/br/ufop/bcc362/maekawa/store/StoreNodeTest.java).
3. ✅ `StoreClient` plugado em `Node.enter()`, condicionado a `STORE_ENABLED=true`.
4. ✅ Épocas + eleição/promoção automática (fencing) quando o primário cai — seção 3.
5. ✅ Hooks de falha nos 3 momentos de F2 + chance probabilística — seção 4.
6. ✅ `StoreHttp` + aba "TP3" do painel — seção 6.
7. ✅ Overlays k8s (`queda-store`, `queda-chance`) + `scripts/local-run.sh STORE_ENABLED=true`.
8. ✅ `verify_store.py` — seção 5 (métricas de tempo ficam para depois, ver limitação).
9. Pendente: rodar `mvn -q test` de verdade (o ambiente onde isto foi escrito não tem Maven/JDK de
   desenvolvimento, só o JRE) e os slides do seminário.
