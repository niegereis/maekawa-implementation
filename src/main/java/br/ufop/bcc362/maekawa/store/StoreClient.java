package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Usado pelo no do Cluster Sync para escrever em R. Contata um endpoint qualquer do Store;
 * se nao for o primario, segue o REDIRECT. Nao tenta adivinhar o primario sozinho - isso e
 * responsabilidade do Store, que e quem sabe sua propria topologia.
 */
public final class StoreClient implements AutoCloseable {
    private static final long WRITE_TIMEOUT_MS = 10_000;

    private final StoreTransport transport;
    private final List<String> endpoints;
    private final Map<RequestId, CompletableFuture<StoreMessage>> waiting = new ConcurrentHashMap<>();
    private volatile String lastKnownPrimary;

    public StoreClient(StoreTransport transport, List<String> endpoints) {
        this.transport = transport;
        this.endpoints = endpoints;
        this.lastKnownPrimary = endpoints.get(0);
        transport.start(this::onMessage);
    }

    private void onMessage(StoreMessage m) {
        CompletableFuture<StoreMessage> fut = waiting.remove(m.requestId());
        if (fut != null) fut.complete(m);
    }

    /** Bloqueia ate COMMITTED ou UNKNOWN (timeout ou qualquer resposta que nao feche o contrato). */
    public StoreResult write(RequestId id, String op) {
        String target = lastKnownPrimary;
        int maxHops = endpoints.size() + 1;
        for (int hop = 0; hop < maxHops; hop++) {
            CompletableFuture<StoreMessage> fut = new CompletableFuture<>();
            waiting.put(id, fut);
            transport.send(new StoreMessage(StoreMessageType.WRITE, transport.self(), target, id, op, 0, -1, null, null));
            StoreMessage reply;
            try {
                reply = fut.get(WRITE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                waiting.remove(id);
                return StoreResult.unknown(id);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return StoreResult.unknown(id);
            } catch (ExecutionException e) {
                throw new IllegalStateException(e);
            }
            if (reply.type() == StoreMessageType.REDIRECT) {
                target = reply.primaryHint();
                lastKnownPrimary = target;
                continue;
            }
            if (reply.type() == StoreMessageType.COMMITTED) {
                return StoreResult.committed(id, reply.seq(), reply.counterValue());
            }
            return StoreResult.unknown(id);
        }
        return StoreResult.unknown(id);
    }

    @Override
    public void close() {
        transport.close();
    }
}
