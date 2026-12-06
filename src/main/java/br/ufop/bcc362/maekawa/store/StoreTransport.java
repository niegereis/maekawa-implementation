package br.ufop.bcc362.maekawa.store;

import java.util.function.Consumer;

/** Canal de mensagens do Cluster Store. Mesma forma do Transport do Sync, protocolo proprio. */
public interface StoreTransport extends AutoCloseable {
    String self();

    void send(StoreMessage m);

    void start(Consumer<StoreMessage> handler);

    @Override
    void close();
}
