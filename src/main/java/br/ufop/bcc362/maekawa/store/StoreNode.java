package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Um membro do Cluster Store: primario ou backup. Quem e primario nao e mais fixo (StoreNodeConfig
 * so da o palpite inicial, pid 0, epoca 0): a partir dai e decidido por eleicao por epoca.
 *
 * Primario: recebe WRITE, deduplica por request_id, atribui (epoch, seq), propaga REPLICATE
 * aos backups e so responde COMMITTED quando a maioria (incluindo ele mesmo) persistiu; se o
 * quorum nao fechar a tempo, responde UNKNOWN - nao e uma rejeicao, e "nao sei".
 *
 * Backup: aplica toda REPLICATE que recebe (o primario ja decidiu a ordem) e confirma com
 * REPLICATE_ACK. Um WRITE que chegue a um backup e respondido com REDIRECT para o primario atual.
 *
 * Eleicao (fault family F2): o primario manda HEARTBEAT periodico aos outros; quem nao e
 * primario e fica sem ouvir por ELECTION_TIMEOUT vira candidato, propoe (epoca atual + 1, seu
 * ultimo seq do log) a todos. Quem recebe so vota a favor se o candidato estiver pelo menos tao
 * atualizado quanto ele mesmo - o enunciado pede explicitamente para nao promover so pelo menor
 * ID. Com a maioria de votos o candidato se promove e manda PROMOTE a todos (inclusive o
 * primario antigo, que se destitui e aborta qualquer escrita pendente como primario). Se ninguem
 * responde (os outros estao caidos), o proprio voto basta depois de mais um timeout: senao o
 * ultimo no vivo ficaria backup para sempre. Epoca so cresce: uma mensagem com epoca menor que
 * a atual e sempre ignorada (fencing).
 */
public final class StoreNode implements AutoCloseable {
    private static final long REPLICATE_ACK_TIMEOUT_MS = 5_000;
    private static final long HEARTBEAT_MS = 300;
    private static final long ELECTION_TIMEOUT_BASE_MS = 3_000;

    private final StoreNodeConfig cfg;
    private final StoreTransport transport;
    private final ReplicationLog log;
    private final List<String> others;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final Map<RequestId, PendingWrite> pending = new ConcurrentHashMap<>();
    private final Random rnd = new Random();

    private final AtomicLong epoch;
    private final AtomicInteger primaryPid;
    private volatile long lastHeartbeatMs = System.currentTimeMillis();

    private final Object electionLock = new Object();
    private long myCandidateEpoch = -1;
    private Set<String> electionAcks;
    /** Alguem vivo recusou esta candidatura (tem log mais novo). Nao promove sozinho nesse caso. */
    private boolean electionNacked;

    private volatile boolean crashed;
    private volatile double crashChance;
    private final AtomicReference<StoreFaultPoint> armedFault = new AtomicReference<>();
    private volatile long lastFaultAtMs = -1;
    private volatile String lastFaultReason;

    private record PendingWrite(CompletableFuture<StoreResult> future, Set<String> acked) {
    }

    public StoreNode(StoreNodeConfig cfg, StoreTransport transport) {
        this(cfg, transport, new ReplicationLog(cfg.persistence()));
    }

    public StoreNode(StoreNodeConfig cfg, StoreTransport transport, ReplicationLog log) {
        this.cfg = cfg;
        this.transport = transport;
        this.log = log;
        this.others = cfg.memberNames().stream().filter(n -> !n.equals(cfg.selfName())).toList();
        this.epoch = new AtomicLong(cfg.epoch());
        this.primaryPid = new AtomicInteger(cfg.primaryPid());
    }

    public void start() {
        transport.start(this::onMessage);
        scheduler.scheduleWithFixedDelay(this::sendHeartbeats, 0, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(this::watchdog, HEARTBEAT_MS, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
    }

    public boolean isPrimary() {
        return cfg.pid() == primaryPid.get();
    }

    public long epoch() {
        return epoch.get();
    }

    public long counter() {
        return log.counter();
    }

    public List<ReplicationLog.Entry> history() {
        return log.history();
    }

    // ------------------------------------------------------------------ falhas (F2)

    /** IDLE dispara agora; os outros dois armam para o proximo WRITE que o primario processar. */
    public void armFault(StoreFaultPoint point) {
        if (point == StoreFaultPoint.IDLE) {
            crashNow("ponto armado: ocioso");
        } else {
            armedFault.set(point);
        }
    }

    public StoreFaultPoint armedFault() {
        return armedFault.get();
    }

    /** Chance (0..1) de cair a cada WRITE que este no processar como primario. */
    public void setCrashChance(double p) {
        this.crashChance = Math.max(0, Math.min(1, p));
    }

    public double crashChance() {
        return crashChance;
    }

    public boolean crashed() {
        return crashed;
    }

    /** Simula a queda: para de processar qualquer mensagem e destrava quem esperava este no. */
    public void crashNow(String reason) {
        crashed = true;
        lastFaultAtMs = System.currentTimeMillis();
        lastFaultReason = reason;
        pending.forEach((id, pw) -> pw.future().complete(StoreResult.unknown(id)));
        System.err.println(cfg.selfName() + ": queda simulada (" + reason + ")");
    }

    /** Simula a volta (restart do processo): limpa o estado de falha e volta a responder. */
    public void revive() {
        crashed = false;
        lastFaultReason = null;
        armedFault.set(null);
        lastHeartbeatMs = System.currentTimeMillis();
        System.err.println(cfg.selfName() + ": recuperado");
    }

    public Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("name", cfg.selfName());
        s.put("pid", cfg.pid());
        s.put("epoch", epoch.get());
        s.put("primary", isPrimary());
        s.put("primary_name", StoreNodeConfig.nodeName(primaryPid.get()));
        s.put("crashed", crashed);
        s.put("crash_chance", crashChance);
        StoreFaultPoint armed = armedFault.get();
        s.put("armed_fault", armed == null ? null : armed.name());
        s.put("last_fault_reason", lastFaultReason);
        s.put("last_fault_at_ms", lastFaultAtMs < 0 ? null : lastFaultAtMs);
        s.put("counter", log.counter());
        s.put("history_len", log.history().size());
        s.put("quorum", cfg.quorum());
        s.put("members", cfg.memberNames());
        s.put("pending", pending.size());
        return s;
    }

    // ------------------------------------------------------------------ mensagens

    private void onMessage(StoreMessage m) {
        if (crashed) return;
        switch (m.type()) {
            case WRITE -> workers.submit(() -> handleWrite(m));
            case REPLICATE -> handleReplicate(m);
            case REPLICATE_ACK -> handleReplicateAck(m);
            case HEARTBEAT -> handleHeartbeat(m);
            case ELECTION -> handleElection(m);
            case ELECTION_ACK -> handleElectionAck(m);
            case ELECTION_NACK -> noteElectionNack(m);
            case PROMOTE -> handlePromote(m);
            default -> System.err.println(cfg.selfName() + ": mensagem inesperada " + m.type());
        }
    }

    private void handleWrite(StoreMessage m) {
        if (crashed) return;
        if (!isPrimary()) {
            transport.send(new StoreMessage(StoreMessageType.REDIRECT, cfg.selfName(), m.from(),
                    m.requestId(), null, epoch.get(), -1, null, StoreNodeConfig.nodeName(primaryPid.get())));
            return;
        }
        if (crashChance > 0 && rnd.nextDouble() < crashChance) {
            crashNow("chance configurada (" + crashChance + ")");
            return;
        }
        ReplicationLog.Entry existing = log.find(m.requestId());
        if (existing != null && existing.committed()) {
            reply(m.from(), StoreResult.committed(m.requestId(), existing.seq(), existing.counterAfter()));
            return;
        }
        if (armedFault.compareAndSet(StoreFaultPoint.RECEIVED_UNCONFIRMED, null)) {
            crashNow("ponto armado: recebido mas nao confirmado");
            return;
        }
        PendingWrite pw = pending.computeIfAbsent(m.requestId(), id -> openPending(id, m.op()));
        StoreResult result;
        try {
            result = pw.future().get(REPLICATE_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            result = StoreResult.unknown(m.requestId());
        } catch (InterruptedException | ExecutionException e) {
            Thread.currentThread().interrupt();
            result = StoreResult.unknown(m.requestId());
        }
        reply(m.from(), result);
    }

    private PendingWrite openPending(RequestId id, String op) {
        ReplicationLog.Entry e = log.beginPending(epoch.get(), id, op);
        Set<String> acked = ConcurrentHashMap.newKeySet();
        acked.add(cfg.selfName());
        PendingWrite pw = new PendingWrite(new CompletableFuture<>(), acked);
        if (acked.size() >= cfg.quorum()) {
            // N=1 so acontece em teste; em producao (N=3) o primario sozinho nunca fecha quorum
            ReplicationLog.Entry committed = log.commit(id);
            pw.future().complete(StoreResult.committed(id, committed.seq(), committed.counterAfter()));
            return pw;
        }
        for (String b : others) {
            transport.send(new StoreMessage(StoreMessageType.REPLICATE, cfg.selfName(), b,
                    id, op, epoch.get(), e.seq(), null, null));
        }
        if (armedFault.compareAndSet(StoreFaultPoint.DURING_PROPAGATION, null)) {
            crashNow("ponto armado: durante a propagacao");
            pw.future().complete(StoreResult.unknown(id));
        }
        return pw;
    }

    private void handleReplicate(StoreMessage m) {
        ReplicationLog.Entry e = log.applyReplicated(m.epoch(), m.seq(), m.requestId(), m.op());
        transport.send(new StoreMessage(StoreMessageType.REPLICATE_ACK, cfg.selfName(), m.from(),
                m.requestId(), null, e.epoch(), e.seq(), e.counterAfter(), null));
    }

    private void handleReplicateAck(StoreMessage m) {
        PendingWrite pw = pending.get(m.requestId());
        if (pw == null || pw.future().isDone()) return;
        pw.acked().add(m.from());
        if (pw.acked().size() >= cfg.quorum()) {
            ReplicationLog.Entry committed = log.commit(m.requestId());
            pw.future().complete(StoreResult.committed(m.requestId(), committed.seq(), committed.counterAfter()));
        }
    }

    private void reply(String to, StoreResult r) {
        StoreMessageType type = r.status() == StoreResult.Status.COMMITTED
                ? StoreMessageType.COMMITTED : StoreMessageType.UNKNOWN;
        transport.send(new StoreMessage(type, cfg.selfName(), to, r.requestId(), null, epoch.get(), r.seq(),
                r.counterValue(), null));
    }

    // ------------------------------------------------------------------ eleicao por epoca

    private void sendHeartbeats() {
        if (crashed || !isPrimary()) return;
        for (String peer : others) {
            transport.send(new StoreMessage(StoreMessageType.HEARTBEAT, cfg.selfName(), peer, null, null,
                    epoch.get(), -1, null, null));
        }
    }

    private void watchdog() {
        if (crashed || isPrimary()) {
            lastHeartbeatMs = System.currentTimeMillis();
            return;
        }
        if (System.currentTimeMillis() - lastHeartbeatMs > electionTimeoutMs()) {
            lastHeartbeatMs = System.currentTimeMillis(); // evita reabrir eleicao a cada ciclo do watchdog
            startElection();
        }
    }

    private long electionTimeoutMs() {
        return ELECTION_TIMEOUT_BASE_MS + cfg.pid() * 300L;
    }

    private void handleHeartbeat(StoreMessage m) {
        if (m.epoch() < epoch.get()) return; // primario antigo, cercado (fencing)
        if (m.epoch() > epoch.get()) adoptEpoch(m.epoch(), StoreNodeConfig.pidOf(m.from()));
        if (StoreNodeConfig.pidOf(m.from()) == primaryPid.get()) lastHeartbeatMs = System.currentTimeMillis();
    }

    private void startElection() {
        if (crashed) return;
        long newEpoch;
        synchronized (electionLock) {
            if (myCandidateEpoch > epoch.get()) return; // ja sou candidato nesta rodada
            newEpoch = epoch.get() + 1;
            myCandidateEpoch = newEpoch;
            electionAcks = ConcurrentHashMap.newKeySet();
            electionAcks.add(cfg.selfName());
            electionNacked = false;
        }
        long mySeq = lastSeq();
        System.err.println(cfg.selfName() + ": inicia eleicao para epoca " + newEpoch + " (seq=" + mySeq + ")");
        for (String peer : others) {
            transport.send(new StoreMessage(StoreMessageType.ELECTION, cfg.selfName(), peer, null, null,
                    newEpoch, mySeq, null, null));
        }
        maybeWinElection(newEpoch, false);
        long started = newEpoch;
        scheduler.schedule(() -> finishUnansweredElection(started), electionTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    /** Sem ACK e sem NACK: os outros nao estao respondendo. O ultimo no vivo assume. */
    private void finishUnansweredElection(long candidateEpoch) {
        boolean alone;
        synchronized (electionLock) {
            alone = electionAcks != null && candidateEpoch == myCandidateEpoch && !electionNacked
                    && electionAcks.size() < cfg.quorum();
        }
        if (alone) maybeWinElection(candidateEpoch, true);
    }

    private void noteElectionNack(StoreMessage m) {
        synchronized (electionLock) {
            if (m.epoch() == myCandidateEpoch) electionNacked = true;
        }
    }

    private void handleElection(StoreMessage m) {
        if (crashed) return;
        long candidateEpoch = m.epoch();
        long candidateSeq = m.seq();
        if (candidateEpoch <= epoch.get()) {
            transport.send(vote(StoreMessageType.ELECTION_NACK, m.from(), candidateEpoch));
            return;
        }
        if (candidateSeq >= lastSeq()) {
            adoptEpoch(candidateEpoch, StoreNodeConfig.pidOf(m.from()));
            transport.send(vote(StoreMessageType.ELECTION_ACK, m.from(), candidateEpoch));
        } else {
            // este no tem dados mais completos que o candidato: nao vota nele e propoe a propria candidatura
            transport.send(vote(StoreMessageType.ELECTION_NACK, m.from(), candidateEpoch));
            startElection();
        }
    }

    private StoreMessage vote(StoreMessageType type, String to, long candidateEpoch) {
        return new StoreMessage(type, cfg.selfName(), to, null, null, candidateEpoch, -1, null, null);
    }

    private void handleElectionAck(StoreMessage m) {
        synchronized (electionLock) {
            if (electionAcks == null || m.epoch() != myCandidateEpoch) return;
            electionAcks.add(m.from());
        }
        maybeWinElection(m.epoch(), false);
    }

    private void maybeWinElection(long candidateEpoch, boolean alone) {
        boolean won;
        synchronized (electionLock) {
            int need = alone ? 1 : cfg.quorum();
            won = electionAcks != null && candidateEpoch == myCandidateEpoch && electionAcks.size() >= need
                    && (!alone || !electionNacked);
            if (won) {
                myCandidateEpoch = -1;
                electionAcks = null;
                electionNacked = false;
            }
        }
        if (!won) return;
        adoptEpoch(candidateEpoch, cfg.pid());
        for (String peer : others) {
            transport.send(new StoreMessage(StoreMessageType.PROMOTE, cfg.selfName(), peer, null, null,
                    candidateEpoch, -1, null, null));
        }
        System.err.println(cfg.selfName() + ": promovido a primario na epoca " + candidateEpoch);
    }

    private void handlePromote(StoreMessage m) {
        adoptEpoch(m.epoch(), StoreNodeConfig.pidOf(m.from()));
        synchronized (electionLock) {
            if (m.epoch() >= myCandidateEpoch) {
                myCandidateEpoch = -1;
                electionAcks = null;
                electionNacked = false;
            }
        }
    }

    /** Epoca so cresce (fencing). Quem deixa de ser primario aborta suas escritas pendentes. */
    private void adoptEpoch(long newEpoch, int newPrimaryPid) {
        if (newEpoch <= epoch.get()) return;
        boolean wasPrimary = isPrimary();
        epoch.set(newEpoch);
        primaryPid.set(newPrimaryPid);
        if (wasPrimary && !isPrimary()) {
            pending.forEach((id, pw) -> pw.future().complete(StoreResult.unknown(id)));
            pending.clear();
            System.err.println(cfg.selfName() + ": destituido; nova epoca " + newEpoch + ", primario "
                    + StoreNodeConfig.nodeName(newPrimaryPid));
        }
    }

    private long lastSeq() {
        List<ReplicationLog.Entry> h = log.history();
        return h.isEmpty() ? 0 : h.get(h.size() - 1).seq();
    }

    @Override
    public void close() {
        workers.shutdownNow();
        scheduler.shutdownNow();
        transport.close();
    }
}
