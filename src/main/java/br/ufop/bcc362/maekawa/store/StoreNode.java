package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.EventLog;
import br.ufop.bcc362.maekawa.common.RequestId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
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
 * Um membro do Cluster Store: primario ou backup. Quem e primario nao e fixo: e decidido por
 * eleicao por epoca quando o primario some.
 *
 * Primario: recebe WRITE, deduplica por request_id, atribui seq, propaga REPLICATE aos backups e
 * so responde COMMITTED quando {@link StoreNodeConfig#confirmNeeded()} membros persistiram; se o
 * quorum nao fechar a tempo, responde UNKNOWN (nao e rejeicao).
 *
 * Eleicao: quem fica sem HEARTBEAT vira candidato e propoe (epoca+1, epoca e seq da sua ultima
 * entrada). Vota a favor quem tem log no maximo tao atualizado (compara epoca da ultima entrada e
 * depois seq). Com a maioria de votos, promove-se e entra em SINCRONIZACAO: pede o log a quem
 * responder, reconstroi o log com {@link ReplicationLog#merge} (uma so aplicacao por request_id),
 * envia o resultado a todos (LOG_PUSH) e so aceita escritas com quorum de 2 reconciliado. Um no
 * sozinho nao sincroniza e fica bloqueado: nao sabe o estado comprometido, e responde UNKNOWN.
 *
 * Catch-up: o heartbeat carrega (epoca, seq, epoca da ultima entrada) do primario; um backup que
 * difere pede o log com LOG_REQUEST("catchup") e reconcilia (ver {@link ReplicationLog#reconcile}).
 *
 * Fencing: epoca so cresce; mensagem de epoca menor e ignorada; primario destituido aborta a
 * escrita pendente e a sincronizacao em curso.
 */
public final class StoreNode implements AutoCloseable {
    private static final long REPLICATE_ACK_TIMEOUT_MS = 3_000;
    private static final long SYNC_WAIT_MS = 3_500;
    private static final long HEARTBEAT_MS = 300;
    private static final long ELECTION_TIMEOUT_BASE_MS = 3_000;
    private static final int EVENT_BUFFER = 500;

    private final StoreNodeConfig cfg;
    private final StoreTransport transport;
    private final ReplicationLog log;
    private final List<String> others;
    private final EventLog eventLog;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final Map<RequestId, PendingWrite> pending = new ConcurrentHashMap<>();
    /** Confirmacoes por entrada ainda nao committed (inclui as que o cliente ja deu por UNKNOWN). */
    private final Map<RequestId, Set<String>> ackSets = new ConcurrentHashMap<>();
    private final Deque<Map<String, Object>> events = new ConcurrentLinkedDeque<>();
    private final Random rnd = new Random();

    private final AtomicLong epoch;
    private final AtomicInteger primaryPid;
    private volatile long lastHeartbeatMs = System.currentTimeMillis();

    private final Object electionLock = new Object();
    private long myCandidateEpoch = -1;
    private Set<String> electionAcks;
    /** Alguem vivo recusou esta candidatura (tem log mais novo). Nao promove sozinho nesse caso. */
    private boolean electionNacked;

    private final Object syncLock = new Object();
    private volatile SyncState syncState;

    private volatile boolean crashed;
    private volatile double crashChance;
    private final AtomicReference<StoreFaultPoint> armedFault = new AtomicReference<>();
    private volatile long lastFaultAtMs = -1;
    private volatile String lastFaultReason;

    private record PendingWrite(CompletableFuture<StoreResult> future, Set<String> acked) {
    }

    /** Sincronizacao de um primario recem-promovido (ver a classe). */
    private static final class SyncState {
        final long epoch;
        final long startedMs = System.currentTimeMillis();
        final Map<String, List<ReplicationLog.Entry>> states = new ConcurrentHashMap<>();
        final Set<String> acked = ConcurrentHashMap.newKeySet();
        final CompletableFuture<Boolean> done = new CompletableFuture<>();
        volatile List<ReplicationLog.Entry> merged;

        SyncState(long epoch) {
            this.epoch = epoch;
        }
    }

    public StoreNode(StoreNodeConfig cfg, StoreTransport transport) {
        this(cfg, transport, new ReplicationLog(cfg.persistence()));
    }

    public StoreNode(StoreNodeConfig cfg, StoreTransport transport, ReplicationLog log) {
        this.cfg = cfg;
        this.transport = transport;
        this.log = log;
        this.others = cfg.memberNames().stream().filter(n -> !n.equals(cfg.selfName())).toList();
        this.eventLog = new EventLog(cfg.selfName(), cfg.pid());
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

    /** Sincronizando (primario promovido ainda sem quorum reconciliado). */
    public boolean syncing() {
        return syncState != null;
    }

    // ------------------------------------------------------------------ falhas (F2)

    /** IDLE dispara agora; os outros dois armam para o proximo WRITE que o primario processar. */
    public void armFault(StoreFaultPoint point) {
        if (point == StoreFaultPoint.IDLE) {
            crashNow("ponto armado: ocioso");
        } else {
            armedFault.set(point);
            emit("STORE_FAULT_ARMED", null, "point", point.name().toLowerCase());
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
        boolean wasPrimary = isPrimary();
        crashed = true;
        lastFaultAtMs = System.currentTimeMillis();
        lastFaultReason = reason;
        abortSync();
        failPending();
        emit("STORE_CRASH", null, "reason", reason, "was_primary", wasPrimary);
        System.err.println(cfg.selfName() + ": queda simulada (" + reason + ")");
    }

    /**
     * Simula a volta (restart do processo): limpa o estado de falha e volta a responder. Se ao
     * cair ainda era primario, volta como primario bloqueado: precisa reconciliar com um quorum
     * antes de aceitar escritas. Se a epoca ja mudou, o primario atual o destitui pelo heartbeat.
     */
    public void revive() {
        crashed = false;
        lastFaultReason = null;
        armedFault.set(null);
        lastHeartbeatMs = System.currentTimeMillis();
        if (isPrimary()) {
            synchronized (syncLock) {
                SyncState s = new SyncState(epoch.get());
                s.acked.add(cfg.selfName());
                syncState = s;
            }
        }
        emit("STORE_REVIVE", null);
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
        s.put("last_seq", log.lastSeq());
        s.put("last_epoch", log.lastEpoch());
        s.put("history_len", log.history().size());
        s.put("quorum", cfg.quorum());
        s.put("confirm", cfg.confirmMode());
        s.put("confirm_needed", cfg.confirmNeeded());
        s.put("members", cfg.memberNames());
        s.put("pending", pending.size());
        SyncState sync = syncState;
        s.put("syncing", sync != null);
        s.put("sync_blocked", sync != null && sync.merged == null);
        return s;
    }

    /** Leitura local: devolve o que este membro tem, sem consultar os outros (pode estar atrasada). */
    public Map<String, Object> read() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("member", cfg.selfName());
        r.put("epoch", epoch.get());
        r.put("primary", isPrimary());
        r.put("counter", log.counter());
        r.put("last_seq", log.lastSeq());
        r.put("policy", "leitura local: nao consulta quorum, pode estar atrasada em relacao a ultima COMMITTED");
        return r;
    }

    /** Eventos recentes deste membro (mais antigo primeiro). */
    public List<Map<String, Object>> events() {
        return List.copyOf(events);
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
            case LOG_REQUEST -> handleLogRequest(m);
            case LOG_STATE -> handleLogState(m);
            case LOG_PUSH -> handleLogPush(m);
            case LOG_PUSH_ACK -> handleLogPushAck(m);
            case REDIRECT, COMMITTED, UNKNOWN -> {
                // respostas ao cliente: nao chegam a um membro
            }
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
        SyncState s = syncState;
        if (s != null && !awaitSync(s)) {
            emit("STORE_BLOCKED", m.requestId(), "reason", "primario sem quorum sincronizado");
            reply(m.from(), StoreResult.unknown(m.requestId()));
            return;
        }
        if (crashed) return;
        if (!isPrimary()) {
            reply(m.from(), StoreResult.unknown(m.requestId()));
            return;
        }
        ReplicationLog.Entry existing = log.find(m.requestId());
        if (existing != null && existing.committed()) {
            emit("STORE_DEDUP", m.requestId(), "seq", existing.seq(), "counter", existing.counterAfter());
            reply(m.from(), StoreResult.committed(m.requestId(), existing.seq(), existing.counterAfter()));
            return;
        }
        if (armedFault.compareAndSet(StoreFaultPoint.RECEIVED_UNCONFIRMED, null)) {
            crashNow("ponto armado: recebido mas nao confirmado");
            return;
        }
        if (hasOtherPending(m.requestId())) {
            // uma entrada anterior ainda nao chegou ao quorum: nao se confirma acima dela
            emit("STORE_BLOCKED", m.requestId(), "reason", "entrada anterior pendente");
            reply(m.from(), StoreResult.unknown(m.requestId()));
            return;
        }
        boolean crashAfterSend = armedFault.compareAndSet(StoreFaultPoint.DURING_PROPAGATION, null);
        PendingWrite pw = pending.computeIfAbsent(m.requestId(),
                id -> openPending(id, m.op(), crashAfterSend));
        if (crashAfterSend) {
            // REPLICATE ja saiu; cai antes de processar os ACKs (fora do computeIfAbsent)
            crashNow("ponto armado: durante a propagacao");
            return;
        }
        StoreResult result;
        try {
            result = pw.future().get(REPLICATE_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            result = StoreResult.unknown(m.requestId());
            emit("STORE_TIMEOUT", m.requestId(), "reason", "quorum nao fechou a tempo");
        } catch (InterruptedException | ExecutionException e) {
            Thread.currentThread().interrupt();
            result = StoreResult.unknown(m.requestId());
        }
        reply(m.from(), result);
    }

    private boolean awaitSync(SyncState s) {
        try {
            return Boolean.TRUE.equals(s.done.get(SYNC_WAIT_MS, TimeUnit.MILLISECONDS));
        } catch (TimeoutException | InterruptedException | ExecutionException e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Abre a entrada pendente e manda REPLICATE. Com {@code crashAfterSend}, marca a queda antes de
     * enviar: os ACKs que chegarem depois sao ignorados (o no ja caiu), e quem trata a queda e o
     * chamador, fora do computeIfAbsent.
     */
    private PendingWrite openPending(RequestId id, String op, boolean crashAfterSend) {
        ReplicationLog.Entry e = log.beginPending(epoch.get(), id, op);
        Set<String> acks = ConcurrentHashMap.newKeySet();
        acks.add(cfg.selfName());
        ackSets.put(id, acks);
        PendingWrite pw = new PendingWrite(new CompletableFuture<>(), acks);
        if (acks.size() >= cfg.confirmNeeded()) {
            // N=1 so acontece em teste; em producao (N=3) o primario sozinho nunca fecha o quorum
            ackSets.remove(id);
            pw.future().complete(commitEntry(id));
            return pw;
        }
        if (crashAfterSend) crashed = true;
        for (String b : others) {
            transport.send(new StoreMessage(StoreMessageType.REPLICATE, cfg.selfName(), b,
                    id, op, epoch.get(), e.seq(), null, null));
        }
        return pw;
    }

    private boolean hasOtherPending(RequestId id) {
        for (ReplicationLog.Entry e : log.pendingEntries()) {
            if (!id.equals(e.requestId())) return true;
        }
        return false;
    }

    /** Cai ou e destituido: pendentes viram UNKNOWN para quem espera, e saem do log. */
    private void failPending() {
        pending.forEach((id, pw) -> pw.future().complete(StoreResult.unknown(id)));
        pending.clear();
        ackSets.clear();
        log.dropPending();
    }

    private StoreResult commitEntry(RequestId id) {
        ReplicationLog.Entry committed = log.commit(id);
        ackSets.remove(id);
        emit("STORE_COMMIT", id, "seq", committed.seq(), "counter", committed.counterAfter());
        StoreResult r = StoreResult.committed(id, committed.seq(), committed.counterAfter());
        PendingWrite pw = pending.remove(id);
        if (pw != null) pw.future().complete(r);
        return r;
    }

    private void handleReplicate(StoreMessage m) {
        if (m.epoch() < epoch.get()) return; // primario destituido: fencing
        if (m.epoch() > epoch.get()) adoptEpoch(m.epoch(), StoreNodeConfig.pidOf(m.from()));
        ReplicationLog.Entry e = log.applyReplicated(m.epoch(), m.seq(), m.requestId(), m.op());
        if (e == null) return; // lacuna ou conflito: nao confirma; o catch-up resolve
        transport.send(new StoreMessage(StoreMessageType.REPLICATE_ACK, cfg.selfName(), m.from(),
                m.requestId(), null, e.epoch(), e.seq(), e.counterAfter(), null));
    }

    private void handleReplicateAck(StoreMessage m) {
        if (m.epoch() != epoch.get() || !isPrimary()) return;
        Set<String> acks = ackSets.get(m.requestId());
        if (acks == null) return;
        acks.add(m.from());
        if (acks.size() >= cfg.confirmNeeded() && ackSets.remove(m.requestId()) != null) {
            commitEntry(m.requestId());
        }
    }

    private void reply(String to, StoreResult r) {
        StoreMessageType type = r.status() == StoreResult.Status.COMMITTED
                ? StoreMessageType.COMMITTED : StoreMessageType.UNKNOWN;
        transport.send(new StoreMessage(type, cfg.selfName(), to, r.requestId(), null, epoch.get(), r.seq(),
                r.counterValue(), null));
    }

    // ------------------------------------------------------------------ heartbeat, catch-up e sincronizacao

    private void sendHeartbeats() {
        if (crashed || !isPrimary()) return;
        long ls = log.lastSeq();
        long le = log.lastEpoch();
        for (String peer : others) {
            transport.send(new StoreMessage(StoreMessageType.HEARTBEAT, cfg.selfName(), peer, null, null,
                    epoch.get(), ls, null, null, le, null));
        }
        // entradas sem quorum ainda: retransmite para quem nao confirmou (idempotente no backup)
        for (ReplicationLog.Entry pe : log.pendingEntries()) {
            Set<String> acks = ackSets.get(pe.requestId());
            if (acks == null) continue;
            for (String b : others) {
                if (acks.contains(b)) continue;
                transport.send(new StoreMessage(StoreMessageType.REPLICATE, cfg.selfName(), b,
                        pe.requestId(), pe.op(), epoch.get(), pe.seq(), null, null));
            }
        }
        SyncState s = syncState;
        if (s == null || s.epoch != epoch.get()) return;
        List<ReplicationLog.Entry> merged = s.merged;
        for (String peer : others) {
            if (merged == null) {
                transport.send(new StoreMessage(StoreMessageType.LOG_REQUEST, cfg.selfName(), peer, null, "sync",
                        epoch.get(), -1, null, null));
            } else if (!s.acked.contains(peer)) {
                transport.send(new StoreMessage(StoreMessageType.LOG_PUSH, cfg.selfName(), peer, null, null,
                        epoch.get(), -1, null, null, null, merged));
            }
        }
    }

    private void handleHeartbeat(StoreMessage m) {
        if (m.epoch() < epoch.get()) return; // primario antigo, cercado (fencing)
        if (m.epoch() > epoch.get()) adoptEpoch(m.epoch(), StoreNodeConfig.pidOf(m.from()));
        if (StoreNodeConfig.pidOf(m.from()) != primaryPid.get()) return;
        lastHeartbeatMs = System.currentTimeMillis();
        long le = m.lastEpoch() == null ? 0 : m.lastEpoch();
        if (m.seq() != log.lastSeq() || le != log.lastEpoch() || !log.contiguousCommitted()) {
            transport.send(new StoreMessage(StoreMessageType.LOG_REQUEST, cfg.selfName(), m.from(), null,
                    "catchup", epoch.get(), -1, null, null));
        }
    }

    private void handleLogRequest(StoreMessage m) {
        if ("sync".equals(m.op())) {
            transport.send(new StoreMessage(StoreMessageType.LOG_STATE, cfg.selfName(), m.from(), null, "sync",
                    epoch.get(), -1, null, null, null, log.history()));
        } else if ("catchup".equals(m.op()) && isPrimary()) {
            transport.send(new StoreMessage(StoreMessageType.LOG_STATE, cfg.selfName(), m.from(), null, "catchup",
                    epoch.get(), -1, null, null, null, log.history()));
        }
    }

    private void handleLogState(StoreMessage m) {
        SyncState s = syncState;
        if ("sync".equals(m.op())) {
            if (s == null || !isPrimary() || s.epoch != epoch.get() || m.epoch() > s.epoch) return;
            s.states.put(m.from(), m.entries() == null ? List.of() : m.entries());
            if (s.merged == null && s.states.size() + 1 >= cfg.quorum()) mergeAndInstall(s);
            return;
        }
        // catch-up de backup: segue o primario atual
        if (m.epoch() < epoch.get()) return;
        if (m.epoch() > epoch.get()) adoptEpoch(m.epoch(), StoreNodeConfig.pidOf(m.from()));
        if (isPrimary() || StoreNodeConfig.pidOf(m.from()) != primaryPid.get()) return;
        if (log.reconcile(m.epoch(), m.entries())) {
            emit("STORE_CATCHUP", null, "from", m.from(), "last_seq", log.lastSeq(), "counter", log.counter());
        }
    }

    private void mergeAndInstall(SyncState s) {
        synchronized (syncLock) {
            if (s.merged != null || syncState != s) return;
            List<List<ReplicationLog.Entry>> sources = new ArrayList<>();
            sources.add(log.history());
            sources.addAll(s.states.values());
            List<ReplicationLog.Entry> merged = ReplicationLog.merge(sources);
            log.reconcile(s.epoch, merged);
            s.merged = merged;
            emit("STORE_MERGE", null, "entries", merged.size(), "sources", sources.size());
        }
        checkSyncDone(s);
    }

    private void handleLogPush(StoreMessage m) {
        if (m.epoch() < epoch.get()) return;
        if (m.epoch() > epoch.get()) adoptEpoch(m.epoch(), StoreNodeConfig.pidOf(m.from()));
        if (StoreNodeConfig.pidOf(m.from()) != primaryPid.get() || isPrimary()) return;
        log.reconcile(m.epoch(), m.entries());
        transport.send(new StoreMessage(StoreMessageType.LOG_PUSH_ACK, cfg.selfName(), m.from(), null, null,
                m.epoch(), -1, null, null));
    }

    private void handleLogPushAck(StoreMessage m) {
        SyncState s = syncState;
        if (s == null || m.epoch() != s.epoch) return;
        s.acked.add(m.from());
        checkSyncDone(s);
    }

    private void checkSyncDone(SyncState s) {
        synchronized (syncLock) {
            if (syncState != s || s.merged == null || s.acked.size() < cfg.quorum()) return;
            syncState = null;
            s.done.complete(true);
            emit("STORE_SYNC_DONE", null, "entries", s.merged.size(), "sync_ms", System.currentTimeMillis() - s.startedMs);
        }
    }

    private void abortSync() {
        synchronized (syncLock) {
            SyncState s = syncState;
            syncState = null;
            if (s != null) s.done.complete(false);
        }
    }

    // ------------------------------------------------------------------ eleicao por epoca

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
        long mySeq = log.lastSeq();
        long myLastEpoch = log.lastEpoch();
        emit("STORE_ELECTION_START", null, "candidate_epoch", newEpoch, "last_seq", mySeq, "last_epoch", myLastEpoch);
        for (String peer : others) {
            transport.send(new StoreMessage(StoreMessageType.ELECTION, cfg.selfName(), peer, null, null,
                    newEpoch, mySeq, null, null, myLastEpoch, null));
        }
        maybeWinElection(newEpoch, false);
        long started = newEpoch;
        scheduler.schedule(() -> finishUnansweredElection(started), electionTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    /** Sem ACK e sem NACK: os outros nao estao respondendo. O ultimo no vivo assume (e se bloqueia). */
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
        if (candidateEpoch <= epoch.get()) {
            transport.send(vote(StoreMessageType.ELECTION_NACK, m.from(), candidateEpoch));
            return;
        }
        long candLastEpoch = m.lastEpoch() == null ? 0 : m.lastEpoch();
        if (upToDate(candLastEpoch, m.seq(), log.lastEpoch(), log.lastSeq())) {
            adoptEpoch(candidateEpoch, StoreNodeConfig.pidOf(m.from()));
            transport.send(vote(StoreMessageType.ELECTION_ACK, m.from(), candidateEpoch));
        } else {
            // este no tem dados mais completos que o candidato: nao vota nele e propoe a propria candidatura
            transport.send(vote(StoreMessageType.ELECTION_NACK, m.from(), candidateEpoch));
            startElection();
        }
    }

    /** Candidato e pelo menos tao atualizado: compara a epoca da ultima entrada e depois o seq. */
    static boolean upToDate(long candLastEpoch, long candSeq, long myLastEpoch, long mySeq) {
        return candLastEpoch > myLastEpoch || (candLastEpoch == myLastEpoch && candSeq >= mySeq);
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
        synchronized (syncLock) {
            SyncState s = new SyncState(candidateEpoch);
            s.acked.add(cfg.selfName());
            syncState = s;
        }
        emit("STORE_PROMOTED", null, "alone", alone);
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

    /** Epoca so cresce (fencing). Quem deixa de ser primario aborta suas escritas e sincronizacao. */
    private void adoptEpoch(long newEpoch, int newPrimaryPid) {
        if (newEpoch <= epoch.get()) return;
        boolean wasPrimary = isPrimary();
        epoch.set(newEpoch);
        primaryPid.set(newPrimaryPid);
        if (wasPrimary && !isPrimary()) {
            abortSync();
            failPending();
            emit("STORE_DEPOSED", null, "new_epoch", newEpoch, "new_primary", StoreNodeConfig.nodeName(newPrimaryPid));
            System.err.println(cfg.selfName() + ": destituido; nova epoca " + newEpoch + ", primario "
                    + StoreNodeConfig.nodeName(newPrimaryPid));
        }
    }

    // ------------------------------------------------------------------ eventos

    /** Registra um evento: buffer para a API (/events) e uma linha JSON em stdout (kubectl logs). */
    private void emit(String event, RequestId id, Object... kvs) {
        Map<String, Object> extra = new LinkedHashMap<>();
        for (int i = 0; i + 1 < kvs.length; i += 2) {
            if (kvs[i + 1] != null) extra.put((String) kvs[i], kvs[i + 1]);
        }
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("event", event);
        e.put("member", cfg.selfName());
        e.put("member_id", cfg.pid());
        e.put("epoch", epoch.get());
        e.put("primary", isPrimary());
        e.put("wall_clock", Instant.now().toString());
        if (id != null) e.put("request_id", id);
        e.putAll(extra);
        synchronized (events) {
            events.addLast(e);
            while (events.size() > EVENT_BUFFER) events.removeFirst();
        }
        eventLog.local(event, id, 0, null, extra);
    }

    @Override
    public void close() {
        workers.shutdownNow();
        scheduler.shutdownNow();
        transport.close();
    }
}
