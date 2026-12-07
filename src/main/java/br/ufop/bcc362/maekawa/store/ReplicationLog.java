package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Estado de R numa replica do Store: o log de operacoes indexado por seq. R = contador = numero
 * de INCR committed no prefixo contiguo do log. Deduplicacao por request_id: um request_id tem no
 * maximo uma entrada INCR efetiva; duplicatas que sobram de trocas de primario viram NOOP (nao
 * alteram o contador) quando o log e reconstruido na promocao (ver {@link #merge}).
 *
 * Invariantes:
 * - seq e contiguo a partir de 1;
 * - uma entrada so e removida/trocada por {@link #reconcile}, que segue o lider da epoca vigente
 *   (entrada de epoca antiga que o lider nao tem e descartada; a do lider substitui).
 */
public final class ReplicationLog {
    public static final String INCR = "INCR";
    public static final String NOOP = "NOOP";

    public record Entry(@JsonProperty("epoch") long epoch,
                        @JsonProperty("seq") long seq,
                        @JsonProperty("request_id") RequestId requestId,
                        @JsonProperty("op") String op,
                        @JsonProperty("counter_after") long counterAfter,
                        @JsonProperty("committed") boolean committed) {
    }

    private final Object lock = new Object();
    private final TreeMap<Long, Entry> bySeq = new TreeMap<>();
    private final Persistence persistence;

    public ReplicationLog(Persistence persistence) {
        this.persistence = persistence;
    }

    // ------------------------------------------------------------------ consultas

    /** Entrada INCR efetiva deste pedido (committed ou ainda pendente), ou null se e inedito. */
    public Entry find(RequestId id) {
        synchronized (lock) {
            for (Entry e : bySeq.values()) {
                if (INCR.equals(e.op()) && Objects.equals(e.requestId(), id)) return e;
            }
            return null;
        }
    }

    public long counter() {
        synchronized (lock) {
            return counterLocked();
        }
    }

    public long lastSeq() {
        synchronized (lock) {
            return lastSeqLocked();
        }
    }

    public long lastEpoch() {
        synchronized (lock) {
            return bySeq.isEmpty() ? 0 : bySeq.lastEntry().getValue().epoch();
        }
    }

    /** Entradas ainda nao confirmadas por quorum (so o primario as tem). */
    public List<Entry> pendingEntries() {
        synchronized (lock) {
            List<Entry> out = new ArrayList<>();
            for (Entry e : bySeq.values()) if (!e.committed()) out.add(e);
            return out;
        }
    }

    /** O log tem lacunas ou entradas nao confirmadas (so vale para um no que nao e primario). */
    public boolean contiguousCommitted() {
        synchronized (lock) {
            long s = 0;
            for (Entry e : bySeq.values()) {
                s++;
                if (e.seq() != s || !e.committed()) return false;
            }
            return true;
        }
    }

    /**
     * Descarta entradas pendentes. Usado quando o no cai ou e destituido: uma entrada que nao
     * chegou ao quorum nunca foi confirmada nem persistida; quem a tiver de fato volta pela
     * reconciliacao com o novo lider.
     */
    public void dropPending() {
        synchronized (lock) {
            bySeq.values().removeIf(e -> !e.committed());
            renumberLocked();
        }
    }

    /** Historico em ordem de sequencia (inclui pendentes do primario), para o verificador e a API. */
    public List<Entry> history() {
        synchronized (lock) {
            return List.copyOf(bySeq.values());
        }
    }

    // ------------------------------------------------------------------ primario

    /** Primario: abre uma entrada pendente (ainda sem quorum) com a proxima sequencia. */
    public Entry beginPending(long epoch, RequestId id, String op) {
        synchronized (lock) {
            long seq = lastSeqLocked() + 1;
            bySeq.put(seq, new Entry(epoch, seq, id, op, 0, false));
            renumberLocked();
            return bySeq.get(seq);
        }
    }

    /** Primario: quorum confirmou; a entrada pendente passa a committed e e persistida. */
    public Entry commit(RequestId id) {
        synchronized (lock) {
            for (Entry e : bySeq.values()) {
                if (!e.committed() && INCR.equals(e.op()) && Objects.equals(e.requestId(), id)) {
                    bySeq.put(e.seq(), new Entry(e.epoch(), e.seq(), id, e.op(), 0, true));
                    renumberLocked();
                    Entry done = bySeq.get(e.seq());
                    persistence.append(done);
                    return done;
                }
            }
            throw new IllegalStateException("nao ha entrada pendente para " + id);
        }
    }

    // ------------------------------------------------------------------ backup

    /**
     * Backup: aplica uma entrada que o primario decidiu replicar. Devolve a entrada se a
     * replicacao pode ser confirmada (aplicada agora, ou ja existente com o mesmo pedido). Devolve
     * null se houver lacuna ou conflito: nesse caso nao se confirma, e o catch-up resolve.
     */
    public Entry applyReplicated(long epoch, long seq, RequestId id, String op) {
        synchronized (lock) {
            Entry at = bySeq.get(seq);
            if (at != null) return Objects.equals(at.requestId(), id) ? at : null;
            if (seq != lastSeqLocked() + 1) return null;
            bySeq.put(seq, new Entry(epoch, seq, id, op, 0, true));
            renumberLocked();
            Entry e = bySeq.get(seq);
            persistence.append(e);
            return e;
        }
    }

    /**
     * Faz este log seguir o lider da epoca {@code leaderEpoch}: entradas que diferem das do lider
     * sao substituidas (a partir da primeira diferenca) e entradas de epoca antiga alem do fim do
     * lider sao descartadas. Entradas da epoca atual alem do fim do lider sao mantidas: vem do
     * proprio lider e ainda vao chegar. Devolve true se algo mudou (e reescreve o arquivo).
     */
    public boolean reconcile(long leaderEpoch, List<Entry> leader) {
        synchronized (lock) {
            if (leader == null) return false;
            List<Entry> sorted = new ArrayList<>(leader);
            sorted.sort((a, b) -> Long.compare(a.seq(), b.seq()));
            boolean changed = false;
            long leaderLast = 0;
            for (Entry l : sorted) {
                leaderLast = Math.max(leaderLast, l.seq());
                Entry mine = bySeq.get(l.seq());
                if (mine != null && sameEntry(mine, l)) {
                    if (!mine.committed() && l.committed()) {
                        bySeq.put(l.seq(), new Entry(mine.epoch(), mine.seq(), mine.requestId(), mine.op(), 0, true));
                        changed = true;
                    }
                    continue;
                }
                bySeq.tailMap(l.seq(), true).clear();
                bySeq.put(l.seq(), new Entry(l.epoch(), l.seq(), l.requestId(), l.op(), 0, true));
                changed = true;
            }
            for (Entry e : new ArrayList<>(bySeq.tailMap(leaderLast, false).values())) {
                if (e.epoch() < leaderEpoch) {
                    bySeq.remove(e.seq());
                    changed = true;
                }
            }
            if (changed) {
                renumberLocked();
                persistence.rewrite(List.copyOf(bySeq.values()));
            }
            return changed;
        }
    }

    // ------------------------------------------------------------------ promocao

    /**
     * Reconstrucao do log na promocao: para cada seq fica a entrada de maior epoca entre as
     * fontes; so o prefixo contiguo de entradas committed conta (um quorum de 2 em 3 membros
     * sempre intersecta o conjunto de quem confirmou, entao nenhuma entrada committed some). Um
     * request_id que apareceu mais de uma vez fica com a entrada de maior epoca; as outras viram
     * NOOP, para que o efeito seja aplicado uma unica vez.
     */
    public static List<Entry> merge(Collection<List<Entry>> sources) {
        Map<Long, Entry> best = new TreeMap<>();
        for (List<Entry> src : sources) {
            for (Entry e : src) {
                if (!e.committed()) continue;
                Entry cur = best.get(e.seq());
                if (cur == null || e.epoch() > cur.epoch()) best.put(e.seq(), e);
            }
        }
        List<Entry> prefix = new ArrayList<>();
        for (long s = 1; best.containsKey(s); s++) prefix.add(best.get(s));

        Map<RequestId, Integer> winner = new HashMap<>();
        for (int i = 0; i < prefix.size(); i++) {
            Entry e = prefix.get(i);
            if (!INCR.equals(e.op())) continue;
            Integer w = winner.get(e.requestId());
            if (w == null || e.epoch() >= prefix.get(w).epoch()) winner.put(e.requestId(), i);
        }
        List<Entry> out = new ArrayList<>();
        for (int i = 0; i < prefix.size(); i++) {
            Entry e = prefix.get(i);
            boolean dup = INCR.equals(e.op()) && winner.get(e.requestId()) != i;
            out.add(new Entry(e.epoch(), e.seq(), e.requestId(), dup ? NOOP : e.op(), 0, true));
        }
        return out;
    }

    // ------------------------------------------------------------------ internos

    private static boolean sameEntry(Entry a, Entry b) {
        return a.epoch() == b.epoch() && a.seq() == b.seq() && Objects.equals(a.requestId(), b.requestId())
                && Objects.equals(a.op(), b.op());
    }

    private long lastSeqLocked() {
        return bySeq.isEmpty() ? 0 : bySeq.lastKey();
    }

    /** Contador = INCR committed no prefixo contiguo; counter_after de cada entrada e recalculado. */
    private long counterLocked() {
        long c = 0;
        for (Entry e : bySeq.values()) {
            if (!e.committed()) break;
            if (INCR.equals(e.op())) c++;
        }
        return c;
    }

    private void renumberLocked() {
        long c = 0;
        boolean prefix = true;
        for (Entry e : new ArrayList<>(bySeq.values())) {
            boolean incr = INCR.equals(e.op());
            if (!e.committed()) prefix = false;
            if (prefix && incr) c++;
            long after = prefix ? c : c + (incr ? 1 : 0);
            if (after != e.counterAfter()) {
                bySeq.put(e.seq(), new Entry(e.epoch(), e.seq(), e.requestId(), e.op(), after, e.committed()));
            }
        }
    }
}
