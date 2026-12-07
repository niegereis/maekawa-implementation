package br.ufop.bcc362.maekawa.store;

import java.util.List;

/**
 * Persistencia local do log, chamada antes de cada ACK (primario conta o proprio voto, backup
 * responde REPLICATE_ACK): e o que da sentido a "confirmacao = quorum com persistencia" do contrato
 * de COMMITTED. {@link #rewrite} substitui o arquivo quando o log e reconciliado com o lider.
 */
public interface Persistence {
    void append(ReplicationLog.Entry entry);

    default void rewrite(List<ReplicationLog.Entry> entries) {
    }

    Persistence NONE = entry -> {
    };
}
