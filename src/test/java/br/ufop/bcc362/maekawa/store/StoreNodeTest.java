package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.concurrent.TimeUnit;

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
    void pontoDuranteAPropagacaoCaiAntesDeConfirmarEOPedidoAplicaUmaVez() throws InterruptedException {
        primary.armFault(br.ufop.bcc362.maekawa.store.StoreFaultPoint.DURING_PROPAGATION);
        RequestId x = new RequestId(0, 1);
        StoreResult r = client.write(x, "INCR");
        assertTrue(primary.crashed());
        // o primario caiu antes de confirmar; o cliente segue os redirecionamentos e o pedido e
        // resolvido pelo novo primario (COMMITTED) ou fica UNKNOWN. Em qualquer caso, um efeito so.
        assertTrue(r.status() == StoreResult.Status.COMMITTED || r.status() == StoreResult.Status.UNKNOWN);
        until(() -> backup1.counter() == 1, 8, "a store-1 nao chegou a aplicar o pedido");
        assertEquals(1, countIncr(backup1, x), "o pedido propagado nao pode ser aplicado duas vezes");
    }

    private static long countIncr(StoreNode n, RequestId id) {
        return n.history().stream().filter(e -> e.committed() && "INCR".equals(e.op())
                && id.equals(e.requestId())).count();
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
    void unicoNoVivoElegeSeMasFicaBloqueadoAteUmOutroVoltar() throws InterruptedException {
        client.write(new RequestId(0, 1), "INCR");
        primary.crashNow("teste");
        backup2.crashNow("teste");

        until(() -> backup1.isPrimary(), 12, "o unico no vivo nao assumiu o primario");
        // sem outro membro para reconciliar o log, nao sabe o estado comprometido: bloqueado
        assertTrue(backup1.syncing(), "o primario sozinho deveria estar bloqueado na sincronizacao");
        StoreClient alone = new StoreClient(net.endpoint("client-alone"), List.of("store-1"));
        StoreResult bloqueado = alone.write(new RequestId(0, 2), "INCR");
        assertEquals(StoreResult.Status.UNKNOWN, bloqueado.status());
        assertEquals(1, backup1.counter(), "a escrita bloqueada nao pode ter sido aplicada");

        backup2.revive();
        until(() -> !backup1.syncing(), 12, "a sincronizacao nao terminou com o segundo membro de volta");
        StoreResult depois = alone.write(new RequestId(0, 3), "INCR");
        assertEquals(StoreResult.Status.COMMITTED, depois.status());
        assertEquals(2, backup1.counter());
        alone.close();
    }

    @Test
    void backupRevividoAlcancaOPrimarioPorCatchUp() throws InterruptedException {
        backup2.crashNow("teste");
        for (int i = 1; i <= 3; i++) {
            assertEquals(StoreResult.Status.COMMITTED, client.write(new RequestId(0, i), "INCR").status());
        }
        assertEquals(3, primary.counter());
        assertEquals(0, backup2.counter(), "backup caido nao pode ter recebido as entradas");

        backup2.revive();
        until(() -> backup2.counter() == 3, 6, "o backup revivido nao alcancou o primario");
        assertEquals(primary.history().size(), backup2.history().size());
    }

    @Test
    void confirmacaoTodosTravaComUmBackupCaido() {
        InMemoryStoreNetwork n2 = new InMemoryStoreNetwork();
        StoreNode p = new StoreNode(StoreNodeConfig.defaults(0, 3).withConfirmAll(true), n2.endpoint("store-0"));
        StoreNode b1 = new StoreNode(StoreNodeConfig.defaults(1, 3), n2.endpoint("store-1"));
        StoreNode b2 = new StoreNode(StoreNodeConfig.defaults(2, 3), n2.endpoint("store-2"));
        p.start();
        b1.start();
        b2.start();
        b2.crashNow("teste");
        StoreClient c = new StoreClient(n2.endpoint("client"), List.of("store-0"));
        StoreResult r = c.write(new RequestId(0, 1), "INCR");
        assertEquals(StoreResult.Status.UNKNOWN, r.status(), "com confirmacao=todos, 2 de 3 nao bastam");
        assertEquals("all", p.status().get("confirm"));
        c.close();
        p.close();
        b1.close();
        b2.close();
        n2.close();
    }

    @Test
    void pedidoMeioPropagadoNaoDuplicaOEfeitoAposTrocaDePrimario() throws InterruptedException {
        // store-2 fora: o primario so consegue propagar a store-1 e cai antes de confirmar
        backup2.crashNow("teste");
        primary.armFault(br.ufop.bcc362.maekawa.store.StoreFaultPoint.DURING_PROPAGATION);
        RequestId x = new RequestId(0, 1);
        assertEquals(StoreResult.Status.UNKNOWN, client.write(x, "INCR").status());
        assertEquals(1, backup1.counter(), "a store-1 aplicou a entrada antes da queda do primario");

        // a store-2 volta vazia; a store-1 assume, sincroniza e o reenvio do mesmo pedido nao duplica
        backup2.revive();
        until(() -> backup1.isPrimary() && !backup1.syncing(), 15, "a troca de primario nao concluiu");
        StoreClient retry = new StoreClient(net.endpoint("client-retry"), List.of("store-1", "store-2"));
        StoreResult r = retry.write(x, "INCR");
        assertEquals(StoreResult.Status.COMMITTED, r.status());
        assertEquals(1L, r.counterValue(), "o reenvio nao pode gerar um segundo incremento");
        assertEquals(1, backup1.counter());
        until(() -> backup2.counter() == 1, 6, "a store-2 nao convergiu");

        StoreResult y = retry.write(new RequestId(0, 2), "INCR");
        assertEquals(2L, y.counterValue());
        retry.close();
    }

    private static void until(BooleanSupplier condition, long seconds, String msg) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail(msg);
            Thread.sleep(25);
        }
    }
}
