package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Estado de R numa replica do Store: um contador e o historico de operacoes aplicadas,
 * indexado por request_id para deduplicacao. Uma entrada so conta para o contador quando
 * "committed" (primario: apos a maioria confirmar; backup: ao receber REPLICATE, que so chega
 * depois que o primario ja decidiu a ordem).
 */
public final class ReplicationLog {
    public record Entry(@JsonProperty("epoch") long epoch,
                        @JsonProperty("seq") long seq,
                        @JsonProperty("request_id") RequestId requestId,
                        @JsonProperty("op") String op,
                        @JsonProperty("counter_after") long counterAfter,
                        @JsonProperty("committed") boolean committed) {
    }

    private final Object lock = new Object();
    private final Map<RequestId, Entry> byRequest = new LinkedHashMap<>();
    private final TreeMap<Long, Entry> bySeq = new TreeMap<>();
    private final Persistence persistence;
    private long nextSeq = 1;
    private long counter = 0;

    public ReplicationLog(Persistence persistence) {
        this.persistence = persistence;
    }

    /** @return a entrada ja existente para este pedido, ou null se e inedito. */
    public Entry find(RequestId id) {
        synchronized (lock) {
            return byRequest.get(id);
        }
    }

    /** Primario: abre uma entrada pendente (ainda sem maioria) e atribui a proxima sequencia. */
    public Entry beginPending(long epoch, RequestId id, String op) {
        synchronized (lock) {
            if (byRequest.containsKey(id)) throw new IllegalStateException("pedido ja aberto: " + id);
            long seq = nextSeq++;
            Entry e = new Entry(epoch, seq, id, op, counter + 1, false);
            byRequest.put(id, e);
            bySeq.put(seq, e);
            return e;
        }
    }

    /** Primario: a maioria confirmou; aplica de fato (conta no contador) e persiste. */
    public Entry commit(RequestId id) {
        synchronized (lock) {
            Entry pending = byRequest.get(id);
            Entry committed = new Entry(pending.epoch(), pending.seq(), id, pending.op(), pending.counterAfter(), true);
            byRequest.put(id, committed);
            bySeq.put(committed.seq(), committed);
            counter = committed.counterAfter();
            persistence.append(committed);
            return committed;
        }
    }

    /**
     * Backup: aplica uma entrada que o primario ja decidiu replicar. Idempotente por
     * request_id: uma REPLICATE repetida (reenvio apos reconexao) nao conta duas vezes.
     */
    public Entry applyReplicated(long epoch, long seq, RequestId id, String op) {
        synchronized (lock) {
            Entry existing = byRequest.get(id);
            if (existing != null) return existing;
            long counterAfter = counter + 1;
            Entry e = new Entry(epoch, seq, id, op, counterAfter, true);
            byRequest.put(id, e);
            bySeq.put(seq, e);
            counter = counterAfter;
            if (seq >= nextSeq) nextSeq = seq + 1;
            persistence.append(e);
            return e;
        }
    }

    public long counter() {
        synchronized (lock) {
            return counter;
        }
    }

    /** Historico em ordem de sequencia, para o verificador reconstruir o estado de R. */
    public List<Entry> history() {
        synchronized (lock) {
            return List.copyOf(bySeq.values());
        }
    }
}
