package br.ufop.bcc362.maekawa.node;

import br.ufop.bcc362.maekawa.common.EventLog;
import br.ufop.bcc362.maekawa.common.LamportClock;
import br.ufop.bcc362.maekawa.common.Message;
import br.ufop.bcc362.maekawa.common.MessageType;
import br.ufop.bcc362.maekawa.common.Priority;
import br.ufop.bcc362.maekawa.common.RequestId;
import br.ufop.bcc362.maekawa.common.Transport;
import br.ufop.bcc362.maekawa.store.StoreClient;
import br.ufop.bcc362.maekawa.store.StoreResult;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Um no do Cluster Sync: junta Requester e Voter, despacha mensagens e expoe
 * acquire / enter / release. Um unico lock protege o estado dos dois papeis; o sleep
 * da secao critica acontece fora do lock, para o no continuar votando enquanto dorme.
 *
 * O modo (Maekawa ligado ou desligado) pode mudar em tempo de execucao por MODE do observador.
 * Cada pedido fixa o modo no acquire e sai com o mesmo modo no release: um pedido que pegou
 * votos sempre os devolve, mesmo que o Maekawa seja desligado enquanto ele esta na secao critica.
 * O MODE tambem pode trazer a duracao da secao critica simulada; ela vale a partir do proximo enter().
 */
public final class Node implements AutoCloseable {
    private final NodeConfig cfg;
    private final String name;
    private final Quorum quorum;
    private final Transport transport;
    private final LamportClock clock = new LamportClock();
    private final EventLog log;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition quorumReached = lock.newCondition();
    private final ReentrantLock clientSerial = new ReentrantLock(true);
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();

    private final Requester requester;
    private final Voter voter;

    private static final long OBSERVER_ACK_TIMEOUT_MS = 10_000;
    private final Map<String, CompletableFuture<Void>> pendingAcks = new ConcurrentHashMap<>();
    /** Lamport fixado em acquire() e repetido nos K REQUESTs do pedido. */
    private long pendingRequestLamport;

    /** Modo atual do no; comeca em SYNC_ENABLED, epoca 0, e segue o que o observador anunciar. */
    private final AtomicReference<Mode> mode;
    /** Modo com que cada pedido em andamento foi admitido (acquire ate release). */
    private final Map<RequestId, Mode> admitted = new ConcurrentHashMap<>();

    /** Duracao da secao critica simulada: sleep uniforme em [minMs, maxMs]. Comeca em CS_MIN_MS/CS_MAX_MS. */
    private final AtomicReference<CriticalSection> cs;
    /** Pausa entre pedidos anunciada pelo observador; null = o cliente usa a do proprio ambiente. */
    private final AtomicReference<long[]> think = new AtomicReference<>();
    /** Sorteio da duracao da secao critica, com a semente de cfg.seed() (Random e thread-safe). */
    private final Random rnd;
    /** null = secao critica simulada (TP2); presente = escreve de verdade no Cluster Store (TP3). */
    private final StoreClient storeClient;

    public record CriticalSection(long minMs, long maxMs) {
        public CriticalSection {
            if (minMs < 0 || maxMs < minMs) throw new IllegalArgumentException("secao critica invalida: " + minMs + ".." + maxMs);
        }
    }

    /** Maekawa ligado ou nao, e a epoca em que esse valor foi anunciado pelo observador. */
    public record Mode(boolean syncEnabled, long epoch) {
    }

    /** No com log padrao (stdout em JSON Lines). */
    public Node(NodeConfig cfg, Quorum quorum, Transport transport) {
        this(cfg, quorum, transport, new EventLog(NodeConfig.nodeName(cfg.pid()), cfg.pid()), null);
    }

    public Node(NodeConfig cfg, Quorum quorum, Transport transport, EventLog log) {
        this(cfg, quorum, transport, log, null);
    }

    /**
     * Monta os dois papeis: Requester pede votos ao quorum S_i deste no; Voter concede o voto
     * deste no a um pedido por vez. Os dois enviam mensagens pelo sendProtocol.
     */
    public Node(NodeConfig cfg, Quorum quorum, Transport transport, EventLog log, StoreClient storeClient) {
        this.cfg = cfg;
        this.name = NodeConfig.nodeName(cfg.pid());
        this.quorum = quorum;
        this.transport = transport;
        this.log = log;
        this.storeClient = storeClient;
        Outbox out = this::sendProtocol;
        this.requester = new Requester(cfg.pid(), quorum.votersOf(cfg.pid()), out);
        this.voter = new Voter(cfg.pid(), cfg.variant(), out);
        this.mode = new AtomicReference<>(new Mode(cfg.syncEnabled(), 0));
        this.cs = new AtomicReference<>(new CriticalSection(cfg.csMinMs(), cfg.csMaxMs()));
        this.rnd = new Random(cfg.seed());
    }

    /**
     * Liga o transporte, registra START no log (variante, quorum, secao critica, semente) e
     * pergunta ao observador o modo atual (MODE_QUERY), para adotar o valor do cluster.
     */
    public void start() {
        transport.start(this::onMessage);
        log.local("START", null, clock.now(), null, Map.of(
                "variant", cfg.variant().name(),
                "sync_enabled", cfg.syncEnabled(),
                "voters", quorum.votersOf(cfg.pid()),
                "n_nodes", quorum.size(),
                "cs_min_ms", cfg.csMinMs(),
                "cs_max_ms", cfg.csMaxMs(),
                "seed", cfg.seed()));
        // pergunta o modo atual: se o pod reiniciou depois de uma troca, adota o valor do cluster
        sendInstrumentation(MessageType.MODE_QUERY, cfg.observerName(), null, mode.get().epoch());
    }

    /** Duracao da secao critica que vale para o proximo enter(). */
    public CriticalSection criticalSection() {
        return cs.get();
    }

    /** Modo que vale para o proximo pedido. */
    public Mode mode() {
        return mode.get();
    }

    /** Id deste processo (0..N-1). */
    public int pid() {
        return cfg.pid();
    }

    /** Papel de pedinte deste no (usado pelos testes para inspecionar o estado). */
    public Requester requester() {
        return requester;
    }

    /** Papel de votante deste no (usado pelos testes para inspecionar o estado). */
    public Voter voter() {
        return voter;
    }

    /** Relogio logico de Lamport deste no. */
    public LamportClock clock() {
        return clock;
    }

    // ------------------------------------------------------------------ API acquire / enter / release

    /**
     * Fixa a prioridade (Lamport, pid), envia REQUEST ao quorum e bloqueia ate reunir os K votos
     * (um LOCKED de cada votante). Com o Maekawa desligado retorna na hora.
     */
    public void acquire(RequestId id) throws InterruptedException {
        tryAcquire(id, Long.MAX_VALUE);
    }

    /**
     * Mesmo que acquire, com limite de espera. Guarda o modo em que o pedido foi admitido,
     * para o release usar o mesmo modo mesmo que o observador troque no meio.
     *
     * @return false se o tempo acabou antes do quorum (o pedido continua pendente).
     */
    public boolean tryAcquire(RequestId id, long timeoutMs) throws InterruptedException {
        Mode m = mode.get();
        admitted.put(id, m); // o release usa este valor, nao o modo do momento
        if (!m.syncEnabled()) {
            log.local("ACQUIRE", id, clock.now(), Set.of(), Map.of("sync_enabled", false, "epoch", m.epoch()));
            return true;
        }
        lock.lock();
        try {
            long lamport = clock.tick();
            Priority prio = new Priority(lamport, cfg.pid());
            pendingRequestLamport = lamport;
            requester.begin(id, prio);
            log.local("REQUEST_SENT", id, lamport, requester.votes(), Map.of("priority", prio));
            long deadline = timeoutMs == Long.MAX_VALUE ? Long.MAX_VALUE : System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            while (!requester.hasQuorum() || !requester.current().map(r -> r.id().equals(id)).orElse(false)) {
                if (timeoutMs == Long.MAX_VALUE) {
                    quorumReached.await();
                } else {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) return false;
                    quorumReached.awaitNanos(left);
                }
            }
            log.local("ACQUIRE", id, clock.now(), requester.votes(), null);
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Secao critica simulada, fora do lock: BEGIN ao observador e espera o registro; sleep;
     * END e espera o registro. Esperar o ACK do END antes do RELEASE garante que o observador
     * ve o fim deste acesso antes do inicio de quem herdar o voto; sem isso ele acusaria
     * sobreposicao que nao existe. O observador continua sem autorizar nada: so confirma que anotou.
     */
    public void enter(RequestId id) throws InterruptedException {
        long epoch = admitted.getOrDefault(id, mode.get()).epoch();
        registerWithObserver(MessageType.BEGIN, MessageType.BEGIN_ACK, id, epoch);
        log.local("ENTER", id, clock.now());
        if (storeClient != null) {
            long t0 = System.nanoTime();
            StoreResult r = storeClient.write(id, "INCR");
            Map<String, Object> extra = new java.util.HashMap<>();
            extra.put("status", r.status().name());
            extra.put("seq", r.seq());
            extra.put("attempts", r.attempts());
            extra.put("latency_ms", (System.nanoTime() - t0) / 1_000_000.0);
            if (r.counterValue() != null) extra.put("counter", r.counterValue());
            log.local("STORE_RESULT", id, clock.now(), null, extra);
        } else {
            CriticalSection c = cs.get();
            long ms = c.minMs() + (c.maxMs() > c.minMs() ? Math.floorMod(rnd.nextLong(), c.maxMs() - c.minMs() + 1) : 0);
            Thread.sleep(ms);
            log.local("EXIT", id, clock.now(), null, Map.of("held_ms", ms));
        }
        registerWithObserver(MessageType.END, MessageType.END_ACK, id, epoch);
    }

    /**
     * Envia BEGIN ou END ao observador e espera o ACK correspondente. Se o observador nao
     * responder em OBSERVER_ACK_TIMEOUT_MS, registra no log e segue: ele e so instrumentacao.
     */
    private void registerWithObserver(MessageType event, MessageType ack, RequestId id, long epoch) throws InterruptedException {
        CompletableFuture<Void> fut = new CompletableFuture<>();
        pendingAcks.put(ackKey(ack, id), fut);
        try {
            sendInstrumentation(event, cfg.observerName(), id, epoch);
            fut.get(OBSERVER_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // o observador e instrumentacao: se ele sumir, o protocolo segue e o log registra
            log.local("OBSERVER_ACK_TIMEOUT", id, clock.now(), null, Map.of("event", event.name()));
        } catch (ExecutionException e) {
            throw new IllegalStateException(e);
        } finally {
            pendingAcks.remove(ackKey(ack, id));
        }
    }

    /** Chave do ACK esperado: tipo + request_id, para casar BEGIN_ACK/END_ACK com o pedido certo. */
    private static String ackKey(MessageType ack, RequestId id) {
        return ack.name() + ":" + id.clientId() + ":" + id.seq();
    }

    /**
     * Devolve os votos: RELEASE a cada votante do quorum. Usa o modo em que o pedido foi
     * admitido; se foi admitido com o Maekawa desligado, nao ha votos e nao faz nada.
     */
    public void release(RequestId id) {
        Mode m = admitted.remove(id);
        if (m == null) m = mode.get();
        if (!m.syncEnabled()) {
            log.local("RELEASE_LOCAL", id, clock.now(), Set.of(), Map.of("sync_enabled", false));
            return;
        }
        lock.lock();
        try {
            requester.release(id);
            log.local("RELEASE_LOCAL", id, clock.now(), Set.of(), null);
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ mensagens

    /**
     * Despacha cada mensagem recebida:
     * ACQUIRE_REQ (cliente pede acesso a R, ainda sem voto nenhum) vira um serveClient em thread propria;
     * REQUEST/LOCKED/FAILED/INQUIRE/RELINQUISH/RELEASE vao para o protocolo;
     * BEGIN_ACK/END_ACK liberam quem espera o observador; MODE aplica o que o observador anunciou.
     */
    private void onMessage(Message m) {
        long lamport = clock.merge(m.lamport());
        switch (m.type()) {
            case ACQUIRE_REQ -> {
                log.message("recv", m, lamport, null);
                workers.submit(() -> serveClient(m));
            }
            case REQUEST, LOCKED, FAILED, INQUIRE, RELINQUISH, RELEASE -> onProtocol(m, lamport);
            case BEGIN_ACK, END_ACK -> {
                CompletableFuture<Void> fut = pendingAcks.get(ackKey(m.type(), m.requestId()));
                if (fut != null) fut.complete(null);
            }
            case MODE -> onMode(m, lamport);
            default -> log.info("mensagem inesperada em no: " + m.type());
        }
    }

    /**
     * Mensagens do Maekawa, sob o lock. Para o Voter: REQUEST (pedido de voto), RELINQUISH
     * (detentor devolveu o voto sem entrar) e RELEASE (detentor saiu de R). Para o Requester:
     * LOCKED (um voto concedido), FAILED (votante priorizou outro pedido) e INQUIRE (votante quer
     * o voto de volta). Quando o LOCKED fecha o quorum, acorda o acquire.
     */
    private void onProtocol(Message m, long lamport) {
        int from = m.processId() != null ? m.processId() : NodeConfig.pidOf(m.from());
        lock.lock();
        try {
            log.message("recv", m, lamport, requester.votes());
            switch (m.type()) {
                case REQUEST -> voter.onRequest(new Request(from, m.requestId(), m.priority()));
                case RELINQUISH -> voter.onRelinquish(m.requestId());
                case RELEASE -> voter.onRelease(m.requestId());
                case LOCKED -> {
                    if (requester.onLocked(from, m.requestId())) quorumReached.signalAll();
                }
                case FAILED -> requester.onFailed(from, m.requestId());
                case INQUIRE -> requester.onInquire(from, m.requestId());
                default -> throw new IllegalStateException(m.type().name());
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Aplica o MODE do observador: Maekawa ligado/desligado (epoca), duracao da secao critica e
     * pausa dos clientes; responde MODE_ACK com o que ficou valendo.
     *
     * O observador e o unico que anuncia modo, e as mensagens dele para este no chegam em ordem
     * (FIFO por destino); por isso o no adota sempre o ultimo MODE recebido, sem comparar epocas.
     * Isso tambem cobre o observador reiniciado, que volta para a epoca 0.
     */
    private void onMode(Message m, long lamport) {
        if (m.syncEnabled() == null || m.epoch() == null) {
            log.info("MODE sem sync_enabled/epoch, ignorado");
            return;
        }
        Mode next = new Mode(m.syncEnabled(), m.epoch());
        Mode prev = mode.getAndSet(next);
        if (!prev.equals(next)) {
            log.local("MODE_CHANGE", null, lamport, null, Map.of(
                    "sync_enabled", next.syncEnabled(), "epoch", next.epoch(),
                    "previous_sync_enabled", prev.syncEnabled(), "previous_epoch", prev.epoch(),
                    "in_flight", admitted.size()));
        }
        if (m.csMinMs() != null && m.csMaxMs() != null) {
            try {
                CriticalSection nextCs = new CriticalSection(m.csMinMs(), m.csMaxMs());
                CriticalSection prevCs = cs.getAndSet(nextCs);
                if (!prevCs.equals(nextCs)) {
                    log.local("CS_CHANGE", null, lamport, null, Map.of(
                            "cs_min_ms", nextCs.minMs(), "cs_max_ms", nextCs.maxMs(),
                            "previous_cs_min_ms", prevCs.minMs(), "previous_cs_max_ms", prevCs.maxMs()));
                }
            } catch (IllegalArgumentException e) {
                log.info("MODE com secao critica invalida, ignorada: " + e.getMessage());
            }
        }
        if (m.thinkMinMs() != null && m.thinkMaxMs() != null && m.thinkMinMs() >= 0 && m.thinkMaxMs() >= m.thinkMinMs()) {
            long[] nextThink = {m.thinkMinMs(), m.thinkMaxMs()};
            long[] prevThink = think.getAndSet(nextThink);
            if (prevThink == null || prevThink[0] != nextThink[0] || prevThink[1] != nextThink[1]) {
                log.local("THINK_CHANGE", null, lamport, null, Map.of(
                        "think_min_ms", nextThink[0], "think_max_ms", nextThink[1]));
            }
        }
        CriticalSection c = cs.get();
        long[] th = think.get();
        long t = clock.tick();
        Message ack = Message.of(MessageType.MODE_ACK, name, m.from(), t, null)
                .withProcessId(cfg.pid()).withMode(next.syncEnabled(), next.epoch())
                .withCriticalSection(c.minMs(), c.maxMs())
                .withThink(th == null ? null : th[0], th == null ? null : th[1]);
        log.message("send", ack, t, null);
        transport.send(ack);
    }

    /**
     * Fluxo completo de um ACQUIRE_REQ do cliente: acquire (junta os votos), enter (BEGIN, sleep,
     * END), release (devolve os votos) e COMMITTED ao cliente. Pedidos do mesmo cliente nunca se sobrepoem.
     */
    private void serveClient(Message req) {
        clientSerial.lock(); // um cliente por no, mas pedidos do mesmo cliente nunca se sobrepoem
        try {
            RequestId id = req.requestId();
            acquire(id);
            enter(id);
            release(id);
            sendCommitted(req.from(), id);
            log.local("COMMITTED", id, clock.now());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clientSerial.unlock();
        }
    }

    /**
     * Envia uma mensagem de protocolo a outro no (implementa o Outbox de Requester e Voter).
     * Chamado sob o lock. REQUEST leva a prioridade fixada no begin; as demais avancam o relogio.
     */
    private void sendProtocol(MessageType type, int toPid, RequestId id) {
        long lamport;
        Message m;
        if (type == MessageType.REQUEST) {
            lamport = pendingRequestLamport; // mesmo valor nos K REQUESTs do pedido
            m = Message.of(type, name, NodeConfig.nodeName(toPid), lamport, id)
                    .withPriority(new Priority(lamport, cfg.pid()))
                    .withProcessId(cfg.pid());
        } else {
            lamport = clock.tick();
            m = Message.of(type, name, NodeConfig.nodeName(toPid), lamport, id).withProcessId(cfg.pid());
        }
        log.message("send", m, lamport, requester.votes());
        transport.send(m);
    }

    /**
     * Responde COMMITTED ao cliente (acesso concluido). Leva a pausa anunciada pelo observador:
     * o cliente usa a partir do proximo pedido.
     */
    private void sendCommitted(String client, RequestId id) {
        long lamport = clock.tick();
        long[] th = think.get();
        Message m = Message.of(MessageType.COMMITTED, name, client, lamport, id).withProcessId(cfg.pid());
        if (th != null) m = m.withThink(th[0], th[1]);
        log.message("send", m, lamport, null);
        transport.send(m);
    }

    /** Envia mensagem de instrumentacao (BEGIN, END, MODE_QUERY) com a epoca do pedido, quando houver. */
    private void sendInstrumentation(MessageType type, String to, RequestId id, Long epoch) {
        long lamport = clock.tick();
        Message m = Message.of(type, name, to, lamport, id).withProcessId(cfg.pid());
        if (epoch != null) m = m.withEpoch(epoch);
        log.message("send", m, lamport, null);
        transport.send(m);
    }

    /** Encerra as threads de atendimento e o transporte. */
    @Override
    public void close() {
        workers.shutdownNow();
        transport.close();
    }
}
