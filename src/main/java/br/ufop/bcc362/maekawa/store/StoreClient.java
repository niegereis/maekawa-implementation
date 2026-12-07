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
 * se nao for o primario, segue o REDIRECT. Se o endpoint nao responder a tempo (pode estar
 * caido, ou foi destituido por uma eleicao e nem sabe dizer para quem redirecionar), tenta o
 * proximo da lista - nao tenta adivinhar quem e o primario atual, so vai rodando ate achar.
 */
public final class StoreClient implements AutoCloseable {
    private static final long WRITE_TIMEOUT_MS = 4_000;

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

    /** Bloqueia ate COMMITTED ou UNKNOWN (sem resposta apos esgotar todos os membros, ou resposta que nao feche o contrato). */
    public StoreResult write(RequestId id, String op) {
        String target = lastKnownPrimary;
        int round = endpoints.indexOf(target);
        if (round < 0) round = 0;
        int maxHops = endpoints.size() + 1;
        int attempts = 0;
        for (int hop = 0; hop < maxHops; hop++) {
            CompletableFuture<StoreMessage> fut = new CompletableFuture<>();
            waiting.put(id, fut);
            attempts++;
            transport.send(new StoreMessage(StoreMessageType.WRITE, transport.self(), target, id, op, 0, -1, null, null));
            StoreMessage reply;
            try {
                reply = fut.get(WRITE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                waiting.remove(id);
                // sem resposta: pode estar caido ou destituido sem conseguir nem redirecionar;
                // tenta o proximo membro da lista em vez de desistir de uma vez
                round = (round + 1) % endpoints.size();
                target = endpoints.get(round);
                continue;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return StoreResult.unknown(id).withAttempts(attempts);
            } catch (ExecutionException e) {
                throw new IllegalStateException(e);
            }
            if (reply.type() == StoreMessageType.REDIRECT) {
                target = reply.primaryHint();
                lastKnownPrimary = target;
                continue;
            }
            if (reply.type() == StoreMessageType.COMMITTED) {
                lastKnownPrimary = target;
                return StoreResult.committed(id, reply.seq(), reply.counterValue()).withAttempts(attempts);
            }
            return StoreResult.unknown(id).withAttempts(attempts);
        }
        return StoreResult.unknown(id).withAttempts(attempts);
    }

    @Override
    public void close() {
        transport.close();
    }
}
