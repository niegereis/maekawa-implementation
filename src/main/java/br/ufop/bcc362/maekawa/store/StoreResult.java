package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;

/**
 * Resultado de uma escrita vista pelo chamador (StoreClient). UNKNOWN cobre tanto timeout
 * quanto qualquer resposta que nao seja COMMITTED: nao prova que o pedido foi rejeitado.
 */
public record StoreResult(Status status, RequestId requestId, long seq, Long counterValue) {
    public enum Status { COMMITTED, UNKNOWN }

    public static StoreResult committed(RequestId id, long seq, long counterValue) {
        return new StoreResult(Status.COMMITTED, id, seq, counterValue);
    }

    public static StoreResult unknown(RequestId id) {
        return new StoreResult(Status.UNKNOWN, id, -1, null);
    }
}
