package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Um membro do Cluster Store: primario (fixo = pid 0 nesta etapa) ou backup.
 *
 * Primario: recebe WRITE, deduplica por request_id, atribui (epoch, seq), propaga REPLICATE
 * aos backups e so responde COMMITTED quando a maioria (incluindo ele mesmo) persistiu; se o
 * quorum nao fechar a tempo, responde UNKNOWN - nao e uma rejeicao, e "nao sei".
 *
 * Backup: aplica toda REPLICATE que recebe (o primario ja decidiu a ordem) e confirma com
 * REPLICATE_ACK. Um WRITE que chegue a um backup e respondido com REDIRECT para o primario.
 */
public final class StoreNode implements AutoCloseable {
    private static final long REPLICATE_ACK_TIMEOUT_MS = 5_000;

    private final StoreNodeConfig cfg;
    private final StoreTransport transport;
    private final ReplicationLog log;
    private final List<String> backups;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<RequestId, PendingWrite> pending = new ConcurrentHashMap<>();

    private record PendingWrite(CompletableFuture<StoreResult> future, Set<String> acked) {
    }

    public StoreNode(StoreNodeConfig cfg, StoreTransport transport) {
        this(cfg, transport, new ReplicationLog(cfg.persistence()));
    }

    public StoreNode(StoreNodeConfig cfg, StoreTransport transport, ReplicationLog log) {
        this.cfg = cfg;
        this.transport = transport;
        this.log = log;
        this.backups = cfg.memberNames().stream().filter(n -> !n.equals(cfg.selfName())).toList();
    }

    public void start() {
        transport.start(this::onMessage);
    }

    public boolean isPrimary() {
        return cfg.isPrimary();
    }

    public long counter() {
        return log.counter();
    }

    public List<ReplicationLog.Entry> history() {
        return log.history();
    }

    private void onMessage(StoreMessage m) {
        switch (m.type()) {
            case WRITE -> workers.submit(() -> handleWrite(m));
            case REPLICATE -> handleReplicate(m);
            case REPLICATE_ACK -> handleReplicateAck(m);
            default -> System.err.println(cfg.selfName() + ": mensagem inesperada " + m.type());
        }
    }

    private void handleWrite(StoreMessage m) {
        if (!cfg.isPrimary()) {
            transport.send(new StoreMessage(StoreMessageType.REDIRECT, cfg.selfName(), m.from(),
                    m.requestId(), null, cfg.epoch(), -1, null, cfg.primaryName()));
            return;
        }
        ReplicationLog.Entry existing = log.find(m.requestId());
        if (existing != null && existing.committed()) {
            reply(m.from(), StoreResult.committed(m.requestId(), existing.seq(), existing.counterAfter()));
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
        ReplicationLog.Entry e = log.beginPending(cfg.epoch(), id, op);
        Set<String> acked = ConcurrentHashMap.newKeySet();
        acked.add(cfg.selfName());
        PendingWrite pw = new PendingWrite(new CompletableFuture<>(), acked);
        if (acked.size() >= cfg.quorum()) {
            // N=1 so acontece em teste; em producao (N=3) o primario sozinho nunca fecha quorum
            ReplicationLog.Entry committed = log.commit(id);
            pw.future().complete(StoreResult.committed(id, committed.seq(), committed.counterAfter()));
        } else {
            for (String b : backups) {
                transport.send(new StoreMessage(StoreMessageType.REPLICATE, cfg.selfName(), b,
                        id, op, cfg.epoch(), e.seq(), null, null));
            }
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
        transport.send(new StoreMessage(type, cfg.selfName(), to, r.requestId(), null, cfg.epoch(), r.seq(),
                r.counterValue(), null));
    }

    @Override
    public void close() {
        workers.shutdownNow();
        transport.close();
    }
}
