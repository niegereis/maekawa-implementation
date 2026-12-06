package br.ufop.bcc362.maekawa.store;

/**
 * Os 3 momentos da familia de falha F2 (enunciado do TP3): quando o elemento do Store cai.
 * IDLE dispara na hora (via StoreHttp); os outros dois armam um gatilho de um tiro que
 * so depara no proximo WRITE processado pelo primario.
 */
public enum StoreFaultPoint {
    /** Cai sem nenhum pedido em andamento. */
    IDLE,
    /** Cai logo apos receber o WRITE, antes de abrir a entrada pendente ou replicar. */
    RECEIVED_UNCONFIRMED,
    /** Cai depois de mandar REPLICATE aos backups, antes de fechar o quorum. */
    DURING_PROPAGATION
}
