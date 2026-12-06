package br.ufop.bcc362.maekawa.store;

/**
 * Persistencia local de uma entrada do log, chamada antes de cada ACK (primario conta o
 * proprio voto, backup responde REPLICATE_ACK): e o que da sentido a "confirmacao = maioria
 * com persistencia" declarado no contrato de COMMITTED.
 */
public interface Persistence {
    void append(ReplicationLog.Entry entry);

    Persistence NONE = entry -> {
    };
}
