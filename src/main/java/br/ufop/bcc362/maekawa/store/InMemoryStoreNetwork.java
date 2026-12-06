package br.ufop.bcc362.maekawa.store;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;

/** Rede em memoria para testes do Cluster Store, no mesmo espirito do InMemoryNetwork do Sync. */
public final class InMemoryStoreNetwork implements AutoCloseable {
    private final Map<String, Endpoint> endpoints = new ConcurrentHashMap<>();
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

    public StoreTransport endpoint(String name) {
        return endpoints.computeIfAbsent(name, Endpoint::new);
    }

    private void route(StoreMessage m) {
        Endpoint dst = endpoints.get(m.to());
        if (dst == null) throw new IllegalStateException("destino desconhecido: " + m.to());
        dst.inbox.add(m);
    }

    @Override
    public void close() {
        pool.shutdownNow();
    }

    private final class Endpoint implements StoreTransport {
        private final String name;
        private final LinkedBlockingQueue<StoreMessage> inbox = new LinkedBlockingQueue<>();
        private volatile boolean running;

        Endpoint(String name) {
            this.name = name;
        }

        @Override
        public String self() {
            return name;
        }

        @Override
        public void send(StoreMessage m) {
            route(m);
        }

        @Override
        public void start(Consumer<StoreMessage> handler) {
            running = true;
            pool.submit(() -> {
                while (running) {
                    try {
                        handler.accept(inbox.take());
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            });
        }

        @Override
        public void close() {
            running = false;
        }
    }
}
