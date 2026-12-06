package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Cluster Store (A1) em rede de memoria: primario fixo = store-0, N = 3, maioria = 2. */
class StoreNodeTest {
    private InMemoryStoreNetwork net;
    private StoreNode primary;
    private StoreNode backup1;
    private StoreNode backup2;
    private StoreClient client;

    @BeforeEach
    void setUp() {
        net = new InMemoryStoreNetwork();
        primary = new StoreNode(StoreNodeConfig.defaults(0, 3), net.endpoint("store-0"));
        backup1 = new StoreNode(StoreNodeConfig.defaults(1, 3), net.endpoint("store-1"));
        backup2 = new StoreNode(StoreNodeConfig.defaults(2, 3), net.endpoint("store-2"));
        primary.start();
        backup1.start();
        backup2.start();
        client = new StoreClient(net.endpoint("client"), List.of("store-0", "store-1", "store-2"));
    }

    @AfterEach
    void tearDown() {
        client.close();
        primary.close();
        backup1.close();
        backup2.close();
        net.close();
    }

    @Test
    void escritaNoPrimarioConfirmaPorMaioriaEAplicaNosTres() throws InterruptedException {
        StoreResult r = client.write(new RequestId(0, 1), "INCR");
        assertEquals(StoreResult.Status.COMMITTED, r.status());
        assertEquals(1L, r.counterValue());
        assertEquals(1, primary.counter());
        // COMMITTED so exige maioria (primario + 1 backup); o 3o pode aplicar um instante depois.
        awaitCounter(backup1, 1);
        awaitCounter(backup2, 1);
    }

    /** O COMMITTED so garante a maioria; o backup restante converge logo em seguida. */
    private static void awaitCounter(StoreNode node, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(2);
        while (node.counter() != expected) {
            if (System.nanoTime() > deadline) {
                assertEquals(expected, node.counter());
            }
            Thread.sleep(5);
        }
    }

    @Test
    void pedidoRepetidoNaoDuplicaOEfeito() {
        RequestId id = new RequestId(0, 1);
        StoreResult first = client.write(id, "INCR");
        StoreResult retry = client.write(id, "INCR");
        assertEquals(first.counterValue(), retry.counterValue());
        assertEquals(1, primary.counter());
    }

    @Test
    void escreverNumBackupRedirecionaAoPrimario() {
        StoreClient directToBackup = new StoreClient(net.endpoint("client-2"), List.of("store-1"));
        StoreResult r = directToBackup.write(new RequestId(1, 1), "INCR");
        assertEquals(StoreResult.Status.COMMITTED, r.status());
        assertEquals(1, primary.counter());
        directToBackup.close();
    }

    @Test
    void contadorCrescePedidoAPedidoNaOrdemDeChegada() {
        for (int i = 1; i <= 5; i++) {
            StoreResult r = client.write(new RequestId(0, i), "INCR");
            assertEquals(StoreResult.Status.COMMITTED, r.status());
            assertEquals(i, r.counterValue());
        }
        assertEquals(5, primary.history().size());
    }

    @Test
    void quedaIdleEReviveVoltamAResponder() throws InterruptedException {
        primary.armFault(br.ufop.bcc362.maekawa.store.StoreFaultPoint.IDLE);
        assertTrue(primary.crashed());
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(8);
        while (System.nanoTime() < deadline && !backup1.isPrimary() && !backup2.isPrimary()) {
            Thread.sleep(50);
        }
        assertTrue(backup1.isPrimary() || backup2.isPrimary(), "nenhum backup assumiu apos a queda ociosa");
        StoreResult duranteQueda = client.write(new RequestId(0, 1), "INCR");
        assertEquals(StoreResult.Status.COMMITTED, duranteQueda.status());
        primary.revive();
        assertFalse(primary.crashed());
        StoreResult depoisDeReviver = client.write(new RequestId(0, 1), "INCR");
        assertEquals(StoreResult.Status.COMMITTED, depoisDeReviver.status());
    }

    @Test
    void pontoDuranteAPropagacaoDeixaUnknownMasBackupsPodemTerAplicado() {
        primary.armFault(br.ufop.bcc362.maekawa.store.StoreFaultPoint.DURING_PROPAGATION);
        StoreResult r = client.write(new RequestId(0, 1), "INCR");
        assertEquals(StoreResult.Status.UNKNOWN, r.status());
        assertTrue(primary.crashed());
    }

    @Test
    void primarioCaidoLevaAEleicaoDeUmBackupEAsEscritasContinuam() throws InterruptedException {
        client.write(new RequestId(0, 1), "INCR"); // garante estado replicado antes da queda
        primary.crashNow("teste de eleicao");

        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(8);
        boolean promovido = false;
        while (System.nanoTime() < deadline) {
            if (backup1.isPrimary() || backup2.isPrimary()) {
                promovido = true;
                break;
            }
            Thread.sleep(50);
        }
        assertTrue(promovido, "nenhum backup assumiu como primario apos a queda");

        StoreResult r = client.write(new RequestId(0, 2), "INCR");
        assertEquals(StoreResult.Status.COMMITTED, r.status());
    }

    @Test
    void unicoNoVivoAssumeQuandoOsOutrosDoisEstaoCaidos() throws InterruptedException {
        client.write(new RequestId(0, 1), "INCR");
        primary.crashNow("teste");
        backup2.crashNow("teste");

        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(12);
        while (System.nanoTime() < deadline && !backup1.isPrimary()) {
            Thread.sleep(50);
        }
        assertTrue(backup1.isPrimary(), "o unico no vivo nao assumiu o primario");
    }
}
