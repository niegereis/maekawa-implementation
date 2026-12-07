package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Mensagem trocada entre membros do Cluster Store e entre um StoreClient e o Store.
 * Uma por linha JSON no fio.
 *
 * @param type         tipo da mensagem
 * @param from         nome do remetente ("store-0", "sync-3")
 * @param to           nome do destinatario
 * @param requestId    pedido a que a mensagem se refere
 * @param op           operacao (WRITE/REPLICATE: "INCR"); em LOG_REQUEST/LOG_STATE: "sync" ou "catchup"
 * @param epoch        epoca do remetente
 * @param seq          seq da entrada (REPLICATE) ou ultimo seq do log (HEARTBEAT, ELECTION)
 * @param counterValue valor de R apos aplicar a entrada (so em COMMITTED)
 * @param primaryHint  endpoint do primario atual (so em REDIRECT)
 * @param lastEpoch    epoca da ultima entrada do log do remetente (HEARTBEAT, ELECTION)
 * @param entries      log completo ou parcial (LOG_STATE, LOG_PUSH)
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record StoreMessage(@JsonProperty("type") StoreMessageType type,
                           @JsonProperty("from") String from,
                           @JsonProperty("to") String to,
                           @JsonProperty("request_id") RequestId requestId,
                           @JsonProperty("op") String op,
                           @JsonProperty("epoch") long epoch,
                           @JsonProperty("seq") long seq,
                           @JsonProperty("counter_value") Long counterValue,
                           @JsonProperty("primary_hint") String primaryHint,
                           @JsonProperty("last_epoch") Long lastEpoch,
                           @JsonProperty("entries") List<ReplicationLog.Entry> entries) {

    @JsonCreator
    public StoreMessage {
    }

    /** Forma curta para as mensagens que nao carregam log nem epoca da ultima entrada. */
    public StoreMessage(StoreMessageType type, String from, String to, RequestId requestId, String op,
                        long epoch, long seq, Long counterValue, String primaryHint) {
        this(type, from, to, requestId, op, epoch, seq, counterValue, primaryHint, null, null);
    }
}
