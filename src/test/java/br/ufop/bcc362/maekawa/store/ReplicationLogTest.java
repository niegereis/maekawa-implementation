package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Reconciliacao e merge do log do Store, sem rede. */
class ReplicationLogTest {
    private static ReplicationLog.Entry e(long epoch, long seq, int client, long reqSeq, String op, boolean committed) {
        return new ReplicationLog.Entry(epoch, seq, new RequestId(client, reqSeq), op, 0, committed);
    }

    @Test
    void mergeDeixaUmaAplicacaoPorRequestId() {
        // epoca 0 pos X em seq 1 e Y em seq 2; a epoca 1 reenviou X em seq 2 (Y nao foi confirmado)
        List<ReplicationLog.Entry> a = List.of(
                e(0, 1, 0, 1, "INCR", true),
                e(0, 2, 0, 2, "INCR", true));
        List<ReplicationLog.Entry> b = List.of(
                e(0, 1, 0, 1, "INCR", true),
                e(1, 2, 0, 1, "INCR", true));
        List<ReplicationLog.Entry> merged = ReplicationLog.merge(List.of(a, b));
        assertEquals(2, merged.size());
        assertEquals(ReplicationLog.NOOP, merged.get(0).op(), "a duplicata de seq 1 vira NOOP");
        assertEquals(ReplicationLog.INCR, merged.get(1).op());
        assertEquals(1, merged.get(1).epoch());
    }

    @Test
    void mergeIgnoraEntradasNaoConfirmadasEFinalComLacuna() {
        List<ReplicationLog.Entry> a = List.of(
                e(0, 1, 0, 1, "INCR", true),
                e(0, 2, 0, 2, "INCR", false),   // pendente: nao conta
                e(0, 3, 0, 3, "INCR", true));   // depois de pendente sem prefixo: fora
        List<ReplicationLog.Entry> merged = ReplicationLog.merge(List.of(a));
        assertEquals(1, merged.size());
    }

    @Test
    void reconcileSegueOLiderEDescarteEpocaAntigaAlemDoFim() {
        ReplicationLog log = new ReplicationLog(Persistence.NONE);
        log.applyReplicated(0, 1, new RequestId(0, 1), "INCR");
        log.applyReplicated(0, 2, new RequestId(0, 2), "INCR");
        log.applyReplicated(0, 3, new RequestId(0, 3), "INCR");
        assertEquals(3, log.counter());

        boolean changed = log.reconcile(1, List.of(
                e(0, 1, 0, 1, "INCR", true),
                e(1, 2, 0, 9, "INCR", true)));
        assertTrue(changed);
        assertEquals(2, log.lastSeq());
        assertEquals(2, log.counter());
        assertNotNull(log.find(new RequestId(0, 9)));
        assertNull(log.find(new RequestId(0, 2)), "a entrada de epoca 0 substituida nao pode sobreviver");
        assertNull(log.find(new RequestId(0, 3)), "a entrada de epoca 0 alem do fim do lider deve sumir");
    }

    @Test
    void applyReplicatedNaoConfirmaComLacuna() {
        ReplicationLog log = new ReplicationLog(Persistence.NONE);
        assertNull(log.applyReplicated(0, 2, new RequestId(0, 2), "INCR"));
        assertEquals(0, log.counter());
    }

    @Test
    void dropPendingRemoveSoAsPendentes() {
        ReplicationLog log = new ReplicationLog(Persistence.NONE);
        log.applyReplicated(0, 1, new RequestId(0, 1), "INCR");
        log.beginPending(0, new RequestId(0, 2), "INCR");
        assertEquals(1, log.pendingEntries().size());
        assertFalse(log.contiguousCommitted());
        log.dropPending();
        assertTrue(log.pendingEntries().isEmpty());
        assertTrue(log.contiguousCommitted());
        assertEquals(1, log.counter());
    }
}
