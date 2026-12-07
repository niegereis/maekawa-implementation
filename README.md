# Exclusão mútua distribuída com o algoritmo de Maekawa

Sete processos disputam o mesmo recurso sem nenhum coordenador central. Cada um pede permissão a um **quórum de 3**, nunca aos 7, e dois quóruns quaisquer sempre se cruzam em exatamente um nó — é esse nó que desempata. Java 21 e Kubernetes, com um observador que registra cada entrada e acusa sobreposições.

![O painel ao vivo dos sete nós durante uma rodada](docs/demo-maekawa.gif)

Os 7 nós, quem emprestou voto para quem e quem está no recurso, em tempo real. No meio da gravação o Maekawa é **desligado com tudo rodando**: o contador de R passa de 1 para 2, a caixa fica vermelha e a tabela de épocas registra as violações. Religado, volta a 1 e a zero violação. A página é a `viz/`, descrita em [Ver os nós e os logs](#ver-os-nós-e-os-logs).

| Cenário | Resultado medido |
|---|---|
| Protocolo ligado, 5 rodadas | **700 acessos, 0 sobreposições**; 10 a 12 mensagens de protocolo por entrada (a teoria prevê de 3√N a 6√N, ou 8 a 16 para N = 7) |
| Protocolo desligado (controle) | 33 sobreposições em 35 acessos, com até 7 processos no recurso ao mesmo tempo |
| Versão básica, sem tratamento de deadlock | 3 pedidos, **0 entradas**: espera circular de votos, sem nenhuma falha nem perda de mensagem |
| Disputa total (sem pausa entre pedidos) | espera mediana de 3,7 s até conseguir o quórum |

Cada número sai de um `report.json` em [evidence/](evidence/README.md), gerado por `scripts/verify.py` a partir dos logs da rodada.

Sete processos independentes (`sync-0` … `sync-6`) sincronizam o acesso de escrita a um recurso hipotético **R** pelo algoritmo de Maekawa (1985), com conjuntos de votação do plano de Fano (K = 3). Há duas versões:

- **básica** (`VARIANT=basic`): REQUEST, LOCKED, RELEASE — entra em deadlock com espera circular de votos, mesmo sem falha nem perda de mensagem;
- **resolução** (`VARIANT=resolution`, padrão): acrescenta FAILED, INQUIRE e RELINQUISH com prioridade por (relógio de Lamport, id), como no artigo.

Um **observador** registra BEGIN/END, confirma o registro (`BEGIN_ACK`/`END_ACK`) e acusa sobreposições; ele não concede permissão nem bloqueia ninguém. O nó espera o ACK do END antes de enviar RELEASE, para que o observador veja o fim de um acesso antes do início do próximo. Sete **clientes**, um por nó, geram `request_id = (client_id, seq)` e esperam COMMITTED.

O Maekawa pode ser **ligado e desligado em tempo de execução** pela API HTTP do observador (`GET`/`POST /mode`); veja [Ligar e desligar o Maekawa em execução](#ligar-e-desligar-o-maekawa-em-execução).

O Kubernetes só orquestra (nomes estáveis, subida, logs). Nenhum `Lease`, lock do etcd ou serviço de nuvem entra na sincronização.

Documentos: [protocolo](docs/protocolo.md) · [as 4 propriedades](docs/propriedades.md) · [roteiro da apresentação](docs/roteiro-apresentacao.md) · [enunciado](docs/BCC362_TP02.pdf) · [evidências](evidence/README.md).

Desenhos (abrir em excalidraw.com): [estados do protocolo](docs/diagrama-processo.excalidraw) · [fluxo do código](docs/fluxo-implementacao.excalidraw) · [topologia](docs/maekawa-topologia.excalidraw) · [cenários](docs/maekawa-cenarios.excalidraw).

## Versões

| Ferramenta | Versão usada |
|---|---|
| Java | OpenJDK 21 (Temurin/Homebrew 21.0.13) |
| Maven | 3.9 |
| Jackson | 2.17.2 · JUnit 5.10.3 |
| Docker | 27+ (runtime `eclipse-temurin:21-jre-alpine`) |
| kubectl / kind | 1.30+ / 0.24+ |
| Terraform / OCI CLI | 1.5+ / opcional (Stop/Start); k3s na VM Ampere |

## Layout

```
src/main/java/br/ufop/bcc362/maekawa/
  Main.java                 ROLE=node|client|observer; tudo por variável de ambiente
  common/                   Message, RequestId, Priority, LamportClock, Transport (TCP e em memória), DeliveryGate, EventLog
  node/                     Quorum (Fano), Requester, Voter, Node (acquire/enter/release)
  client/Client.java        gera pedidos, espera COMMITTED
  observer/Observer.java    conta ativos em R, grava VIOLATION, guarda e anuncia o modo (épocas)
  observer/ObserverHttp.java API HTTP do frontend: /mode, /stats, /healthz
  store/                    TP3 (trilha A1): StoreNode (primário/backup, eleição, falhas F2),
                            StoreClient, StoreHttp (API /status, /fault, /crash, /revive, /chance)
src/test/java/...           QuorumTest, PriorityTest, VoterTest, RequesterTest, DeadlockScenarioTest, ClusterContentionTest,
                            ModeSwitchTest, ObserverHttpTest, StoreNodeTest
k8s/base                    namespace, ConfigMap, StatefulSet sync (7) e store (3), Deployment observer, Job clients
k8s/overlays/*              sem-protocolo · deadlock · normal · alta-contencao · desigual · queda-store · queda-chance
k8s/observability           Grafana + Loki + Promtail (logs ao vivo; sem LoadBalancer)
viz/                        painel (ao vivo, replay, grupos, fila, TP3) a partir dos JSON Lines
infra/oci/                  Terraform Always Free (A1.Flex + VCN + NSG SSH) e cloud-init do k3s
scripts/                    local-run.sh · kind-up.sh · oci-*.sh · run-experiment.sh · verify.py ·
                            verify_store.py · viz.sh · obs-up.sh
```

## Rodar

### Testes (sem rede, sem Docker)

```bash
mvn test
```

`DeadlockScenarioTest` liga os 7 nós por uma rede em memória: a versão básica trava com p0={p0,p2}, p1={p1,p5}, p2={p3,p6}; a variante conclui os três pedidos sem sobreposição.

### Processos locais em TCP (sem Kubernetes)

```bash
mvn -q -DskipTests package
scripts/local-run.sh                       # contínuo (padrão): 7 nós + observador + 7 clientes, até Ctrl-C
scripts/local-run.sh 5 0 0                 # rodada finita: 5 acessos por cliente, sem pausa
python3 scripts/verify.py logs/local/<timestamp>
```

Portas: `localhost:7200..7206`, observador `:7300` e API HTTP do observador `:7380` (`BASE` muda a base; `HTTP_PORT` muda a da API; a 7000 é do AirPlay no macOS).

### Ligar e desligar o Maekawa em execução

`SYNC_ENABLED` é só o modo **inicial**. Com tudo rodando, o observador expõe uma API HTTP (porta 8080 no cluster; `HTTP_PORT=0` desliga) para o frontend de observabilidade:

| Rota | O que faz |
|---|---|
| `GET /mode` | modo atual, época, quantos nós confirmaram (`acked`/`nodes`), `settled` e a época de cada nó |
| `POST /mode` | corpo `{"sync_enabled": false}` (ou `?sync_enabled=false`): troca o modo e anuncia aos 7 nós |
| `GET /stats` | contadores do observador, no total e por época, mais o modo |
| `POST /reset` | zera os contadores (violações, BEGIN/END, máximo em R, tabela por época); devolve o mesmo que `/stats` |
| `GET /healthz` | `{"status":"ok"}` |

As respostas são JSON com `Access-Control-Allow-Origin` (`HTTP_CORS_ORIGIN`, padrão `*`).

```bash
kubectl -n maekawa port-forward svc/observer 8080:8080
curl -s localhost:8080/mode
curl -s -XPOST -H 'Content-Type: application/json' -d '{"sync_enabled": false}' localhost:8080/mode
curl -s localhost:8080/stats
```

Como funciona:

- **O observador é a fonte do modo.** Ele guarda `sync_enabled` e uma **época** em memória. Cada troca abre uma época nova, e o observador manda `MODE` aos 7 nós. Cada nó guarda o valor num `AtomicReference` e responde `MODE_ACK`. O observador continua sem conceder nada: o modo só diz se os nós pedem votos antes de entrar.
- **Cada pedido fixa o modo no `acquire`** e sai com o mesmo modo no `release`. Um pedido que pegou votos sempre os devolve, mesmo que o Maekawa seja desligado enquanto ele está na seção crítica. A troca vale a partir do próximo pedido de cada nó.
- **Transição:** por alguns instantes convivem pedidos dos dois modos. Uma violação só conta para a época quando os 7 nós já confirmaram a época e todos os acessos ativos foram admitidos nela; as demais aparecem em `transition_violations` e no log como `VIOLATION` com `"transition": true`.
- **Reinício:** ao subir, o nó manda `MODE_QUERY` e adota a resposta. Se o observador reiniciar, ele volta ao `SYNC_ENABLED` do ConfigMap, na época 0, e reanuncia o modo a cada nó no primeiro contato. Por isso o observador e os nós precisam ler o mesmo `SYNC_ENABLED` (no cluster, ambos usam o ConfigMap `experiment`).

O `verify.py` continua avaliando a rodada inteira: numa rodada `normal` em que o Maekawa foi desligado no meio, ele vai acusar as violações da época sem protocolo. Para comparar as fases, use `GET /stats` ou os campos `epoch`/`transition` dos eventos `VIOLATION`.

### TP3: Cluster Store (primário + 2 backups, trilha A1)

`STORE_ENABLED=true` faz `Node.enter()` escrever de verdade no Cluster Store (3 processos,
`store-0..store-2`) em vez de dormir na seção crítica simulada. Local:

```bash
STORE_ENABLED=true scripts/local-run.sh 10 0 0          # rodada finita, 10 acessos por cliente
python3 scripts/verify_store.py logs/local/<timestamp>  # classifica cada pedido e checa as réplicas
```

Confirmação: `STORE_CONFIRM=quorum` (padrão, 2 de 3) ou `all` (3 de 3). Quem é primário muda em tempo de
execução: eleição por época, vence quem tiver o log mais completo (não o menor id), e o novo primário
sincroniza o log com um quorum antes de aceitar escritas. Um nó sozinho fica bloqueado e responde `UNKNOWN`.
A leitura (`GET /read`) é local e pode estar atrasada. Detalhes do protocolo em
[`docs/plano-tp3.md`](docs/plano-tp3.md).

Cada membro expõe uma API HTTP (`StoreHttp`, porta `STORE_HTTP_PORT`, padrão `7500` + ordinal):

| Rota | O que faz |
|---|---|
| `GET /status` | época, primário?, contador, último seq, caído?, modo de confirmação, sincronizando? |
| `GET /read` | leitura local de R (não consulta quorum) |
| `GET /log` | entradas do log deste membro |
| `GET /events` | eventos recentes (`STORE_CRASH`, `STORE_PROMOTED`, `STORE_COMMIT`, ...) |
| `POST /fault` | `{"point": "idle"\|"received_unconfirmed"\|"during_propagation"}`: os 3 momentos de F2 |
| `POST /crash` · `POST /revive` | cai agora · volta a responder |
| `POST /chance` | `{"value": 0.0..1.0}`: chance de cair a cada escrita recebida como primário |

#### Campanha de falhas (as três repetições do enunciado)

```bash
scripts/store-campaign.sh 3                       # normal, idle, received_unconfirmed,
                                                  # during_propagation, backup_crash, backup_crash_all
scripts/store-campaign.sh 3 idle                  # um cenário só
```

Cada rodada vai para `logs/campaign/<cenário>/<rep>` e o resumo para `logs/campaign/resumo.md`
(gerado por `scripts/store_metrics.py`): tempo sem atender pedidos, tempo de recuperação, promoção,
sincronização, reenvios, latência p50/p95, repetições de efeito e perdas.

#### Ver o experimento acontecendo no painel

1. Em um terminal, deixe uma rodada contínua rodando (sem número de acessos):

   ```bash
   STORE_ENABLED=true scripts/local-run.sh
   ```

2. Em outro terminal, abra o painel:

   ```bash
   scripts/viz.sh          # http://127.0.0.1:8765
   ```

3. No painel, clique na aba **TP3**. Ela mostra:
   - **cartões dos membros**: quem é primário, primário sincronizando ou bloqueado, backup, caído, época e contador;
   - **Linha do tempo do experimento**: queda, candidatura, promoção, reconstrução do log, sincronização,
     cada confirmação (`COMMITTED`) e cada pedido repetido (dedup), dos três membros em ordem de tempo;
   - **Log de R no primário**: seq, época, request_id, contador e se está confirmado.
4. Para disparar a falha ao vivo, use os botões de cada cartão ("Ocioso", "Recebido, sem confirmar",
   "Durante a propagação", "Cair agora", "Reviver"). A linha do tempo mostra a falha, a eleição e a
   sincronização em alguns segundos. Para repetir a campanha inteira em paralelo com o painel, rode
   `scripts/store-campaign.sh` em outro terminal enquanto o painel está aberto.

Em Kubernetes: `k8s/overlays/queda-store` (dispara a falha ao vivo pelo painel) e
`k8s/overlays/queda-chance` (`STORE_CRASH_CHANCE=0.05` desde a subida).

### Kubernetes local (kind)

```bash
scripts/kind-up.sh                         # cria o cluster, build, kind load, recria nós/observador e sobe clientes contínuos
IMAGE=maekawa:dev scripts/run-experiment.sh sem-protocolo 1
IMAGE=maekawa:dev scripts/run-experiment.sh deadlock 1
IMAGE=maekawa:dev scripts/run-experiment.sh normal 1 --accesses 30   # 10-50 por cliente; default do overlay
IMAGE=maekawa:dev scripts/run-suite.sh      # 1+1+3+3+1; copia report.json para evidence/
IMAGE=maekawa:dev scripts/run-suite.sh --accesses 10
```

### Oracle Cloud Always Free (k3s numa VM Ampere)

Ver [infra/README.md](infra/README.md): uma `VM.Standard.A1.Flex` (2 OCPU, 12 GiB, arm64) na home region, k3s, túnel SSH. Os manifests são os mesmos do kind.

```bash
cd infra/oci && cp terraform.tfvars.example terraform.tfvars   # preencher
terraform init && terraform apply
export OCI_HOST=$(terraform output -raw public_ip)
cd ../..
scripts/oci-kubeconfig.sh
# noutro terminal: scripts/oci-tunnel.sh
export KUBECONFIG=$PWD/kubeconfig-oci
scripts/oci-load-image.sh
IMAGE=maekawa:dev scripts/oci-apply-base.sh          # pods e o front na VM
# noutro terminal: ssh -N -L 8766:127.0.0.1:8765 ubuntu@$OCI_HOST
# http://127.0.0.1:8766
IMAGE=maekawa:dev scripts/run-suite.sh
scripts/oci-stop.sh
```

## Experimentos e verificação

`scripts/run-experiment.sh <overlay> <rep>` aplica o overlay, reinicia nós e observador (estado e relógios zerados), dispara o Job, recolhe `kubectl logs` em `logs/<overlay>/<rep>/` e roda `scripts/verify.py`, que imprime `report.json`:

- violações e máximo de ativos em R (observador);
- pedidos sem COMMITTED, timeouts;
- mensagens **de protocolo** por tipo e por entrada (BEGIN/END/COMMITTED ficam fora da conta);
- espera até o quórum (mediana, p90, máximo), medida com relógio monotônico no próprio nó;
- `config`: N, K, variante, seção crítica, pausa entre pedidos, acessos por cliente e a **semente** de cada processo, tirados do evento START de cada um.

**Sementes.** A duração da seção crítica (nó) e a pausa entre pedidos (cliente) são sorteadas com `java.util.Random` semeado: o nó *i* usa `RANDOM_SEED + i` e o cliente *i* usa `RANDOM_SEED + 1000 + i`. O `run-experiment.sh` sorteia `RANDOM_SEED` (ou usa o que vier no ambiente: `RANDOM_SEED=1234 scripts/run-experiment.sh normal 1`), põe no ConfigMap e grava em `run.json`; cada processo registra a sua no START. A semente fixa os sorteios, não a execução inteira: a ordem das mensagens na rede continua variando entre rodadas.

O verificador falha se: rodada normal tiver violação ou pedido sem COMMITTED; rodada `sem-protocolo` **não** tiver violação; rodada `deadlock` tiver algum COMMITTED.

| Overlay | O que mostra |
|---|---|
| `sem-protocolo` | `SYNC_ENABLED=false`: o observador acusa sobreposição (a instrumentação enxerga) |
| `deadlock` | versão básica, 3 pedidos simultâneos, gate segura 3 REQUESTs por 20 s (a partir da primeira mensagem retida): ninguém entra, Job falha de propósito |
| `normal` ×3 | 20 acessos por cliente, pausa 1–5 s, zero violação (nas evidências, `normal/2` e `normal/3` foram demos de troca de modo; ver [evidence/README.md](evidence/README.md)) |
| `alta-contencao` ×3 | sem pausa; aparecem FAILED, INQUIRE, RELINQUISH |
| `desigual` | client-0 sem pausa, demais normais; distribuição de espera |
| `normal-4` ×3 | quantidade de participantes: a carga `normal` com 4 nós e 4 clientes (`N_NODES=4`, grade 2×2, K = 3); compara com `normal` (7 nós) |
| `normal-13` (opcional) | a carga `normal` com 13 nós (plano projetivo de ordem 3, K = 4); fora da suíte: `scripts/run-experiment.sh normal-13 1` |

**Tamanho do cluster.** `N_NODES` escolhe os conjuntos de votação: 7 é o padrão (plano de Fano, K = 3); 4 usa a grade 2×2 (S<sub>i</sub> = linha + coluna de p<sub>i</sub>, K = 3); 13 usa o plano projetivo de ordem 3 (K = 4). Os grupos dependem de N, então trocar o tamanho reinicia nós, observador e clientes.

Resultado de referência numa máquina local (7 clientes × 5 acessos, sem pausa, CS 20–80 ms): 35 entradas, 0 violações, 11,9 mensagens de protocolo por entrada (teoria: 3√N a 6√N ≈ 8 a 16 para N = 7), 96 FAILED, 2 INQUIRE, 2 RELINQUISH.

## Ver os nós e os logs

O desenho dos 7 processos **não** é o Grafana. É a página `viz/`, que abre **ao vivo**: votos (`LOCKED`/`RELEASE`), quem está em R (`BEGIN`/`END`) e sobreposições aparecem enquanto a rodada acontece.

```bash
scripts/viz.sh          # rodada do scripts/local-run.sh · http://127.0.0.1:8765
scripts/viz.sh --k8s    # rodada no kind/k3s (run-experiment.sh) · http://127.0.0.1:8765
```

- **Sem flag:** segue os `*.jsonl` da rodada mais recente em `logs/` (troca sozinha quando começa outra) e fala com o observador em `127.0.0.1:7380`.
- **`--k8s`:** segue `kubectl logs -f` do observador e dos `sync-i` e mantém sozinho um `port-forward` do observador em `127.0.0.1:18080`, refeito quando o `run-experiment.sh` recria o pod. Não precisa de `port-forward` manual.
- `OBSERVER_URL`, `LIVE_DIR` e `K8S_NAMESPACE` sobrescrevem os padrões.

Aba **Ao vivo**:

- **Experimento:** liga e desliga o Maekawa, mostra a época, quais dos 7 nós confirmaram a troca e as violações por época (as da troca ficam à parte).
- **Seção crítica:** muda o sleep dentro de R (`cs_min_ms`–`cs_max_ms`) em todos os nós, a partir do próximo acesso de cada um. "Sleep ×2" dobra o valor atual, o que deixa os votos e as sobreposições mais fáceis de acompanhar. Não abre época nova. Também pela API: `POST /mode` com `{"cs_min_ms": 2000, "cs_max_ms": 4000}`.
- **Frequência de pedidos:** muda a pausa de cada cliente entre um pedido e o próximo (`think_min_ms`–`think_max_ms`), com tudo rodando: o observador anuncia aos nós no `MODE`, e cada nó repassa ao seu cliente no COMMITTED seguinte (sem reiniciar pod). "Mais pedidos ×2" divide a pausa por 2, "Menos pedidos ÷2" dobra, "Sem pausa" zera. A linha "observado" mostra os acessos a R por segundo nos últimos 10 s. Com o Maekawa ligado essa taxa tem teto em 1 / (duração média da seção crítica), cerca de 1,7 acessos/s com 200–1000 ms: abaixo disso, menos pausa não aumenta a taxa, só a fila. Também pela API: `POST /mode` com `{"think_min_ms": 500, "think_max_ms": 1500}`.
- **Em R agora / Violações** e os últimos eventos.
- **Zerar contadores:** zera violações, BEGIN/END, máximo em R e a tabela por época no observador, para medir um trecho da rodada do zero (por exemplo, depois de religar o Maekawa). Não mexe no modo, na época nem em quem está em R. Fica no log como `COUNTERS_RESET`, com os valores anteriores. O `verify.py` continua contando todas as violações do log da rodada.
- **Pods** (só com `--k8s`), com o número de clientes rodando ao lado:
  - **Reiniciar pods:** recria o observador e os 7 nós com estado limpo (modo, sleep e contadores voltam ao ConfigMap) e dispara de novo o Job de clientes em modo **contínuo** (`CONTINUOUS=true` no env do Job). É o miolo do `run-experiment.sh`, sem trocar de overlay nem recolher logs.
  - **Rodada finita:** igual, mas cada cliente faz os `ACCESSES` pedidos do ConfigMap e termina (`CONTINUOUS=false`).
  - **Parar clientes:** apaga o Job de clientes; nós e observador continuam no ar.
  - **Nós no cluster: 4 / 7:** troca o tamanho com tudo rodando (cerca de 25 s): para os nós, muda `N_NODES`, sobe 4 ou 7 nós, um observador novo e os clientes em modo contínuo. A página acompanha sozinha: com 4 nós o desenho vira a **grade 2×2** (cada grupo é um "L" com o canto no seu nó), e grupos, filas e o "próximo" seguem a topologia nova. Rodadas de 13 nós não têm desenho: a página avisa e mostra só os contadores e o log.

**Contínuo é o padrão.** O ConfigMap base tem `CONTINUOUS: "true"`: os clientes pedem sem parar até o Job ser apagado, e `ACCESSES` é ignorado. O `kind-up.sh` já sobe assim, e o `local-run.sh` sem argumentos também. As rodadas da suíte (`run-experiment.sh`, `run-suite.sh`) continuam finitas: todo overlay põe `CONTINUOUS: "false"`, e o `run-experiment.sh` força `false` mesmo se um overlay esquecer, porque o `verify.py` precisa de um COMMITTED por pedido. No modo contínuo o cliente não desiste de um pedido lento: a cada `REQUEST_TIMEOUT_MS` (60 s) sem COMMITTED ele registra `SLOW_REQUEST` e continua esperando, para uma seção crítica longa ("Sleep ×2" várias vezes) não derrubar o Job inteiro. Na rodada finita o tempo limite continua valendo, porque é como o `verify.py` detecta travamento. `ACCESSES=0` com `CONTINUOUS=false` é um cliente que não pede nada (clientes 3 a 6 do overlay `deadlock`). Numa rodada finita, cada cliente sai depois dos seus pedidos e o Job não recria clientes (`restartPolicy: Never`, `backoffLimit: 0`).

A aba **Grupos** lista os 7 conjuntos de votação (S<sub>i</sub> do plano de Fano). Passar o mouse sobre um grupo, ou sobre um nó no desenho, destaca o grupo daquele nó (a linha e os 3 nós) e mostra na aba a quem ele pede voto, para quem ele vota e o nó que divide com cada outro grupo. O desenho continua ao vivo enquanto essa aba está aberta. No canto do desenho, o quadrado **Recurso R** mostra quantos processos estão em R naquele momento e quais (borda vermelha quando há sobreposição). O **próximo** a entrar aparece com um tom claro da cor dele, um anel tracejado girando, a etiqueta "PRÓXIMO" e "k/3 votos" (também no quadrado do recurso). É uma estimativa: entre quem está pedindo, o de melhor prioridade (Lamport, id), a mesma regra dos votantes; os votos que ele já tem aparecem ao lado, mas não mudam a ordem. Sem Maekawa não há pedidos de voto, então não há próximo.

A aba **Fila** mostra, ao vivo, quem está esperando para entrar em R. A **fila de pedidos** lista cada nó que pediu e ainda não entrou: posição, prioridade (Lamport, id), votos que já tem, de quais votantes ainda falta voto e há quanto tempo espera; o 1º é o próximo. A **fila em cada votante** fica ao lado do desenho (sempre visível, ao vivo ou no replay): para cada nó, com quem está o voto dele e quem espera por esse voto, na ordem de prioridade. É essa fila local que existe no Maekawa; a fila de pedidos é uma estimativa montada a partir delas. Logo abaixo dela, **Relógio de Lamport (L, id)** mostra a prioridade do pedido de quem está em R e dos 2 próximos da fila, com os votos que já têm. Embaixo de cada nó do desenho aparece só em quem ele votou (`voto → X`), ou `em R`. Passar o mouse numa linha destaca o grupo do nó.

A aba **Replay** reproduz rodadas gravadas: `logs/<overlay>/<rep>/*.jsonl` ou arquivos escolhidos na tela, com pausa, passo e velocidade. O replay avança **um evento por tick**, com o intervalo escolhido na tela (1 tick a cada 1, 2, 3, 5 ou 10 segundos). Cada evento fica o mesmo tempo na tela, então o acesso a R é um BEGIN e depois um END, sem esperar o sleep real da seção crítica, e as rajadas de mensagens do mesmo milissegundo (numa rodada `normal`, 82% dos intervalos entre eventos são menores que 5 ms) passam uma a uma. A linha do evento atual mostra `t+…`, o tempo real desde o início da rodada.

Os logs de eventos (Ao vivo e Replay) têm rolagem interna e infinita: mostram os últimos 200 eventos e carregam mais 200 a cada vez que se rola até o topo. No fim da lista, acompanham os eventos novos; quem subiu para ler não é puxado de volta. A rodada "exemplo sintético" só ensina os botões; não é a suíte da Oracle. Espaço pausa, setas andam um evento.

O Grafana mostra **gráficos e a lista de logs**, no mesmo cluster, namespace `observability` (o experimento não apaga). Sem porta pública:

```bash
scripts/obs-up.sh
kubectl -n observability port-forward svc/grafana 3000:3000
```

Login `admin` / `maekawa`. Pasta **Maekawa**: mensagens por tipo, violações e o texto JSON. Promtail só lê pods de `maekawa`.

## Logs

Uma linha JSON por evento em stdout:

```json
{"event":"LOCKED","process":"sync-2","process_id":2,"lamport":14,"ts_monotonic_ns":...,"wall_clock":"...","kind":"protocol","direction":"send","peer":"sync-0","request_id":{"client_id":0,"seq":3},"quorum_granted":[]}
```

`kind` é `protocol`, `instrumentation` ou `local`. `wall_clock` é só informativo; nenhuma métrica compara horários de hosts diferentes.

## Sobre o trabalho

Desenvolvido para **BCC362 — Sistemas Distribuídos** (UFOP), na trilha de algoritmos, opção **A6 — Maekawa**. O [enunciado completo](docs/BCC362_TP02.pdf) está no repositório.

O que o enunciado pede e onde cada ponto é atendido:

| Requisito | Onde |
|---|---|
| Pelo menos 5 clientes e 5 processos no Cluster Sync, em processos ou contêineres separados | 7 nós (`StatefulSet`) e 7 clientes (`Job` indexado), um pod cada — [k8s/base](k8s/base) |
| Cada cliente conhece apenas um elemento do Cluster Sync | `client-i` só fala com `sync-i` |
| `request_id` único, por exemplo (client_id, sequencial) | `RequestId.java`; o timestamp físico fica no log, mas não substitui o relógio lógico |
| 10 a 50 acessos de escrita por cliente | 20 por cliente nos overlays (`ACCESSES`) |
| Seção crítica com sleep aleatório de 0,2 a 1 s | `CS_MS=200..1000` |
| Responder COMMITTED; cliente espera de 1 a 5 s e repete | `THINK_MS=1000..5000`, `Client.java` |
| `acquire(R, request_id)` e `release(R, request_id)`, separando sincronização da seção crítica | `Node.acquire` e `Node.release`; a seção crítica roda fora do lock do nó |
| Sem coordenador fixo que mantenha todas as autorizações | o observador só registra e acusa; não concede nem bloqueia |
| Processos independentes comunicando pela rede (nada de mutex local ou memória compartilhada) | TCP entre pods — `common/Transport` |
| **A6:** conjuntos de votação com interseção par a par | plano de Fano, validado em `Quorum.validate()` — [protocolo §1](docs/protocolo.md) |
| **A6:** cada votante concede uma permissão por vez | `Voter.java` |
| **A6:** apresentar os conjuntos e justificar a exclusão mútua | [protocolo §1 e §4](docs/protocolo.md), [as 4 propriedades](docs/propriedades.md) |
| **A6:** mostrar que a versão básica gera deadlock mesmo sem falhas | overlay `deadlock` com `VARIANT=basic`: 3 pedidos, 0 entradas — [evidence/deadlock](evidence/README.md) |
| **A6:** variante documentada de resolução, com as mensagens adicionais | FAILED, INQUIRE e RELINQUISH com prioridade `(lamport, id)` — [protocolo §5](docs/protocolo.md) |
| **A6:** usar 7 ou 9 nós | 7 (`N_NODES=7`; 4 e 13 também funcionam) |
| Apresentar logs e verificação automática da propriedade esperada | JSON Lines por processo e `scripts/verify.py`, que falha a rodada se a propriedade for violada — [evidence/](evidence/README.md) |
| Seminário: ensinar como a solução funciona e demonstrar execução concorrente | [roteiro da apresentação](docs/roteiro-apresentacao.md) e a visualização ao vivo em `viz/` |

Fora do que foi pedido, por decisão própria: execução em Kubernetes (kind e k3s na Oracle Cloud), troca de modo em tempo de execução para ligar e desligar o Maekawa durante a rodada, e o painel ao vivo dos sete nós.

## TP3: cobertura do enunciado (trilha A1, família F2)

O enunciado do TP3 está em [`BCC362_TP03.pdf`](BCC362_TP03.pdf). Os itens abaixo são os da trilha A1 e da família F2. Os resultados medidos estão em [`docs/evidence-tp3`](docs/evidence-tp3/README.md).

| Requisito | Onde |
|---|---|
| Pelo menos 5 clientes e 5 processos no Sync | 7 clientes e 7 nós do Sync (`scripts/local-run.sh`; `StatefulSet` e `Job` em [k8s/base](k8s/base)) |
| Cluster Store com pelo menos 3 membros | `store-0`, `store-1` e `store-2`: 1 primário e 2 backups |
| Cliente localiza o primário que pode escrever | um membro que não é primário responde `REDIRECT` com `primary_hint`, e o `StoreClient` segue; ver [`docs/plano-tp3.md`](docs/plano-tp3.md) |
| 10 a 50 pedidos por cliente | 30 por cliente na campanha (`ACCESSES`, em `scripts/store-campaign.sh`) |
| `request_id` = (client_id, sequência), mantido nos reenvios | `StoreClient` e `ReplicationLog.Entry` |
| R com contador e histórico observáveis | contador em `/read`; histórico em `/log` e no log persistido de cada membro |
| Deduplicação no caminho de atualização | `StoreNode.handleWrite`; testes `pedidoMeioPropagadoNaoDuplicaOEfeitoAposTrocaDePrimario` e `pontoDuranteAPropagacaoCaiAntesDeConfirmarEOPedidoAplicaUmaVez` em `StoreNodeTest` |
| `COMMITTED` só com o critério declarado | quórum de 2 de 3 (padrão) ou todos com `STORE_CONFIRM=all`; teste `confirmacaoTodosTravaComUmBackupCaido` |
| Quantas réplicas confirmam, o que é persistido, garantias | [`docs/plano-tp3.md`](docs/plano-tp3.md): entrada no log append-only com fsync antes do ACK |
| Timeout como resultado desconhecido (`UNKNOWN`) | `STORE_RESULT` com `UNKNOWN` quando o quórum não fecha em 3 s; o cliente reenvia o mesmo `request_id` |
| A1: primário e 2 backups, ordem atribuída pelo primário | `REPLICATE` com `seq` e época |
| A1: confirmação por todos ou quórum, com o efeito demonstrado | `STORE_CONFIRM` e a campanha `backup_crash_all` (100 `UNKNOWN` em 630 pedidos) |
| A1: política de leitura local | `GET /read` não consulta quórum; a política está em [`docs/plano-tp3.md`](docs/plano-tp3.md) |
| A1: versão em cada réplica | época e `seq` em `/status`, nos cartões do painel e no log |
| A1: distinguir queda de backup da queda do primário | cenários `backup_crash` e `backup_crash_all` |
| A1: eleição com nova época, sem menor ID | `upToDate(lastEpoch, seq)` em `StoreNode`: vence o log mais completo |
| A1: primário antigo não volta a escrever | fencing: época maior aborta a escrita pendente e emite `STORE_DEPOSED` |
| F2 momento 1: sem operação em andamento | cenário `idle` |
| F2 momento 2: após receber o pedido, antes da confirmação | cenário `received_unconfirmed` |
| F2 momento 3: durante a propagação, com interrupção controlada | cenário `during_propagation` |
| Hooks e pausas controladas, documentados | `POST /fault {"point": ...}`, `POST /chance {"value": ...}` e `POST /crash`, descritos no README e em [`docs/plano-tp3.md`](docs/plano-tp3.md) |
| Carga sem falhas como referência | cenário `normal` |
| Pelo menos 3 repetições por cenário | `scripts/store-campaign.sh 3`; 3 rodadas em cada um dos 6 cenários |
| Tempo sem atender, recuperação, latência p50 e p95, concluídos, reenvios, repetições de efeito, perdidos, convergência | `scripts/store_metrics.py`, com o resumo em [`docs/evidence-tp3/resumo.md`](docs/evidence-tp3/resumo.md) |
| Verificador: aplicado uma vez, mais de uma vez, não aplicado, desconhecido | `scripts/verify_store.py`; a saída de cada rodada está em `verify.txt` |
| Comparar confirmados com o histórico reconstruído de R | `verify_store.py`: o cruzamento `COMMITTED` × classe do verificador |
| Código, README, configuração, scripts, hooks, logs e verificador | este repositório; logs selecionados em [`docs/evidence-tp3`](docs/evidence-tp3/README.md) |
| Execução reproduzível e sem credenciais no repositório | scripts sem segredos; `logs/` fica fora do git e é regenerado pela campanha |
| Limitações da família não escolhida (F1) | [`docs/plano-tp3.md`](docs/plano-tp3.md) |
| Apresentação de 10 a 15 slides | **não feito**, excluído do escopo a pedido |

Limitações que o próprio experimento não cobre: tudo roda em localhost, então não há medição de queda de host nem de partição de rede; os tempos são de uma máquina só.
