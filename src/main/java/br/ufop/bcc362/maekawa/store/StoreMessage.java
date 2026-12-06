package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.RequestId;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Mensagem trocada entre membros do Cluster Store e entre um StoreClient e o Store.
 * Uma por linha JSON no fio, igual ao Message do Sync, mas em protocolo proprio.
 *
 * @param type         tipo da mensagem
 * @param from         nome do remetente ("store-0", "sync-3")
 * @param to           nome do destinatario
 * @param requestId    pedido a que a mensagem se refere
 * @param op           operacao (so em WRITE/REPLICATE; por ora sempre "INCR")
 * @param epoch        epoca do primario que originou a entrada
 * @param seq          numero de sequencia da entrada no log (-1 quando ainda nao atribuido)
 * @param counterValue valor de R apos aplicar a entrada (so em COMMITTED/REPLICATE_ACK)
 * @param primaryHint  endpoint do primario atual (so em REDIRECT)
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
                           @JsonProperty("primary_hint") String primaryHint) {

    @JsonCreator
    public StoreMessage {
    }
}
